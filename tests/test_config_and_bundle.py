import copy
import importlib.util
import warnings
from pathlib import Path

import pytest

from ingestion.config import ConfigError, check_identity_isolation, load_project, validate

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("render_bundle", ROOT / "scripts/render_bundle.py")
renderer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(renderer)


def test_real_templates_cannot_accidentally_deploy():
    for env in ["dev", "prod"]:
        with pytest.raises(ConfigError, match="Unresolved"):
            load_project(ROOT, env)


def test_complete_example_config_validates(config):
    validate(config)


def test_source_cannot_be_owned_twice(config):
    config["processing_groups"][1]["sources"].append("s1")
    with pytest.raises(ConfigError, match="already owned"):
        validate(config)


def test_four_members_supported_by_renderer(config):
    config["processing_groups"] = [
        g for g in config["processing_groups"] if g["id"] not in {"s1", "s2"}
    ]
    group = next(g for g in config["processing_groups"] if g["id"] == "combined")
    group["sources"] += ["s1", "s2"]
    for sid in ["s1", "s2"]:
        config["source_paths"][sid] = group["trigger"]["url"] + sid
        group["gold"]["joins"].append(
            {
                "source": sid,
                "condition": f"s4.id = {sid}.id",
                "how": "left",
                "relationship": "many_to_one",
                "right_unique_keys": ["id"],
                "left_unique_keys": [],
            }
        )
    validate(config)
    bundle = renderer.render(config)
    assert set(bundle["resources"]["pipelines"]) == {
        "s3_pipeline",
        "s6_pipeline",
        "combined_pipeline",
    }


def test_gate_dependency_and_compute(config):
    bundle = renderer.render(config)
    assert len(bundle["resources"]["pipelines"]) == 5
    for group in config["processing_groups"]:
        job = bundle["resources"]["jobs"][group["id"]]
        assert job["max_concurrent_runs"] == 1
        assert job["tasks"][2]["depends_on"] == [{"task_key": "ready", "outcome": "true"}]
        assert job["tasks"][3]["depends_on"] == [{"task_key": "process"}]
        assert job["tasks"][2]["pipeline_task"]["full_refresh"] is False
        assert "schedule" not in job
        assert "job_clusters" not in job
        assert bundle["resources"]["pipelines"][group["id"] + "_pipeline"]["serverless"] is True


def test_dev_and_prod_resources_and_state_are_isolated():
    dev, prod = [load_project(ROOT, env, strict=False) for env in ["dev", "prod"]]
    assert dev["workspace"]["root_path"] != prod["workspace"]["root_path"]
    assert dev["unity_catalog"]["catalog"] != prod["unity_catalog"]["catalog"]
    assert dev["unity_catalog"]["staging_url"] != prod["unity_catalog"]["staging_url"]
    assert {g["job_name"] for g in dev["processing_groups"]}.isdisjoint(
        {g["job_name"] for g in prod["processing_groups"]}
    )


def test_gold_requires_all_member_join_definitions(config):
    group = next(g for g in config["processing_groups"] if g["gold_enabled"])
    group["gold"]["joins"] = []
    with pytest.raises(ConfigError, match="every group member"):
        validate(config)


def test_reserved_and_unreviewed_configuration_rejected(config):
    bad = copy.deepcopy(config)
    bad["sources"]["s1"]["transformations_reviewed"] = False
    with pytest.raises(ConfigError, match="not been reviewed"):
        validate(bad)
    config["processing_groups"][0]["id"] = "health"
    with pytest.raises(ConfigError, match="Reserved"):
        validate(config)


def test_job_and_pipeline_keys_are_unique_and_referenced(config):
    resources = renderer.render(config)["resources"]
    assert not set(resources["jobs"]) & set(resources["pipelines"])
    for group in config["processing_groups"]:
        reference = resources["jobs"][group["id"]]["tasks"][2]["pipeline_task"]["pipeline_id"]
        assert reference == "${resources.pipelines." + group["id"] + "_pipeline.id}"


def test_deployment_and_runtime_must_differ(config):
    config["auth"]["runtime_client_id"] = config["auth"]["deployment_client_id"].upper()
    with pytest.raises(ConfigError, match="different service principals"):
        validate(config)


@pytest.mark.parametrize(
    "root", ["/Workspace/Shared/file_ingestion/dev", "/Workspace/Users/runtime/dev"]
)
def test_code_must_be_deployed_to_the_deployment_identity_folder(config, root):
    config["workspace"]["root_path"] = root
    with pytest.raises(ConfigError, match="root_path"):
        validate(config)


def test_runtime_identity_can_run_but_not_manage(config):
    target = renderer.render(config)["targets"]["dev"]
    assert target["run_as"] == {"service_principal_name": "runtime"}
    assert target["permissions"] == [
        {"service_principal_name": "deploy", "level": "CAN_MANAGE"},
        {"service_principal_name": "runtime", "level": "CAN_RUN"},
    ]


def auth(deployment, runtime):
    return {"deployment_client_id": deployment, "runtime_client_id": runtime}


@pytest.mark.parametrize(
    "other", [auth("prod-deploy", "DEV-RUN"), auth("dev-run", "x"), auth("x", "dev-deploy")]
)
def test_runtime_identity_cannot_be_reused_across_environments(other):
    with pytest.raises(ConfigError, match="separate runtime"):
        check_identity_isolation("dev", auth("dev-deploy", "dev-run"), "prod", other)


def test_shared_deployment_identity_is_allowed_with_a_warning():
    with pytest.warns(UserWarning, match="share one deployment"):
        check_identity_isolation("dev", auth("same", "dev-run"), "prod", auth("same", "prod-run"))


@pytest.mark.parametrize("prod", [auth("prod-deploy", "prod-run"), auth("<X_ID>", "<Y_ID>")])
def test_separate_or_unfinished_prod_identities_pass_without_warning(prod):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        check_identity_isolation("dev", auth("dev-deploy", "dev-run"), "prod", prod)
