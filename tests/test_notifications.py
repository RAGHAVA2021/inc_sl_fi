import copy
import importlib.util
import json
from pathlib import Path

import pytest
import yaml

from ingestion.logic_app import workflow_resource

ROOT = Path(__file__).resolve().parents[1]


def script(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"scripts/{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def app():
    return {
        "location": "australiaeast",
        "entra_security_group_name": "Finance's Data Operations",
        "sender_mailbox": "ingestion@example.com",
        "max_recipients": 500,
    }


def test_group_name_is_escaped_and_only_security_groups_are_resolved():
    body = workflow_resource(
        app(),
        {
            "123": {
                "environment": "dev",
                "host": "https://test.azuredatabricks.net",
                "stage_map": {},
            }
        },
    )
    uri = body["properties"]["parameters"]["group_lookup_uri"]["value"]
    from urllib.parse import unquote

    assert "Finance''s Data Operations" in unquote(uri)
    assert "securityEnabled eq true" in unquote(uri)


def test_native_notifications_have_workspace_allowlist_and_no_job_compute_dependency():
    definition = workflow_resource(app(), {})["properties"]["definition"]
    assert definition["triggers"]["receive"]["type"] == "Request"
    condition = definition["actions"]["Allowed_workspace"]
    assert "parameters('routes')" in condition["expression"]
    assert condition["else"]["actions"]["Reject"]["inputs"]["statusCode"] == 403
    actions = condition["actions"]
    assert actions["Acknowledge"]["inputs"]["statusCode"] == 202
    assert "Failed" in actions["Failure_lines"]["runAfter"]["Inspect_run"]
    assert actions["Deliver"]["runAfter"] == {"Outcome": ["Succeeded"]}


def test_group_membership_is_paginated_and_mail_missing_or_over_cap_fails():
    definition = workflow_resource(app(), {})["properties"]["definition"]
    group = definition["actions"]["Allowed_workspace"]["actions"]["Deliver"]["actions"][
        "Unique_security_group"
    ]
    actions = group["actions"]
    assert actions["Member_pages"]["type"] == "Until"
    assert "missing_mail" in actions["Validate_recipients"]["expression"]
    assert "max_recipients" in actions["Validate_recipients"]["expression"]
    assert "next_page" in actions["Validate_recipients"]["expression"]
    mail = actions["Validate_recipients"]["actions"]["Send_email"]["inputs"]
    assert mail["authentication"]["type"] == "ManagedServiceIdentity"
    assert mail["body"]["message"]["bccRecipients"] == "@variables('recipients')"
    assert "dataset" in mail["body"]["message"]["body"]["content"]


def test_failed_pipeline_events_are_scoped_to_failed_task_not_latest_update():
    definition = workflow_resource(app(), {})["properties"]["definition"]
    inspect = definition["actions"]["Allowed_workspace"]["actions"]["Inspect_run"]["actions"]
    branch = inspect["Failed_tasks"]["actions"]["Classify_task"]
    uri = branch["actions"]["Pipeline_events"]["inputs"]["uri"]
    assert "start_time" in uri and "end_time" in uri and "max_results=100" in uri
    assert "pipeline_id" in uri and "timestamp desc" in uri
    assert "latest" not in uri
    assert branch["actions"]["Pipeline_events"]["runAfter"] == {"Pipeline_task": ["Succeeded"]}


class API:
    def __init__(self, existing=None):
        self.existing = existing
        self.puts = 0

    def call(self, method, url, **kwargs):
        if method == "GET":
            return copy.deepcopy(self.existing)
        self.puts += 1
        self.existing = copy.deepcopy(kwargs["body"])
        return copy.deepcopy(self.existing)


def test_notification_deployment_creates_once_and_preserves_identity_metadata():
    deploy = script("deploy_notifications")
    desired = {
        "tags": {"managed-by": deploy.MANAGED_BY, "configuration-sha256": "first"},
        "properties": {},
    }
    api = API()
    deploy.ensure_owned(api, "resource", copy.deepcopy(desired))
    deploy.ensure_owned(api, "resource", copy.deepcopy(desired))
    assert api.puts == 1
    api.existing["tags"]["identity-app-id"] = "approved-identity"
    desired["tags"]["configuration-sha256"] = "second"
    with pytest.raises(ValueError, match="--update"):
        deploy.ensure_owned(api, "resource", copy.deepcopy(desired))
    updated = deploy.ensure_owned(api, "resource", copy.deepcopy(desired), update=True)
    assert updated["tags"]["identity-app-id"] == "approved-identity"


def test_unrelated_existing_app_is_never_silently_overwritten():
    deploy = script("deploy_notifications")
    with pytest.raises(ValueError, match="not managed"):
        deploy.ensure_owned(
            API({"tags": {}}), "resource", {"tags": {"configuration-sha256": "x"}}, update=True
        )


def test_all_jobs_receive_native_success_and_failure_destinations(config):
    render = script("render_bundle")
    config["notifications"] = {"enabled": True, "destination_id": "destination-123"}
    resources = render.render(config)["resources"]
    for job in resources["jobs"].values():
        assert job["webhook_notifications"] == {
            "on_success": [{"id": "destination-123"}],
            "on_failure": [{"id": "destination-123"}],
        }
    assert "LogicApp" not in json.dumps(resources)
    config["notifications"]["destination_id"] = None
    with pytest.raises(ValueError, match="Deploy notification"):
        render.render(config)


@pytest.mark.parametrize("separate", [False, True])
def test_environment_routes_and_provisioning_is_disabled(tmp_path, config, monkeypatch, separate):
    deploy = script("deploy_notifications")
    (tmp_path / "config").mkdir()
    settings = {
        "enabled": True,
        "apps": {
            "shared": {
                **app(),
                "subscription_id": "subscription",
                "resource_group": "notifications",
                "logic_app_name": "ingestion-status",
                "key_vault_name": "ingestion-vault",
                "callback_secret_name": "callback",
                "monitoring_emails": ["operations@example.com"],
                "permissions_confirmed": True,
            }
        },
        "environments": {
            "dev": {"app": "shared", "workspace_id": "123", "destination_name": "dev"},
            "prod": {"app": "shared", "workspace_id": "456", "destination_name": "prod"},
        },
    }
    if separate:
        settings["apps"]["prod"] = {**settings["apps"]["shared"], "logic_app_name": "prod-status"}
        settings["environments"]["prod"]["app"] = "prod"
    (tmp_path / "config/notifications.yml").write_text(yaml.safe_dump(settings))
    for env in ["dev", "prod"]:
        env_config = copy.deepcopy(config)
        env_config["environment"] = env
        (tmp_path / f"config/{env}.yml").write_text(yaml.safe_dump(env_config))
    monkeypatch.setattr(deploy, "ROOT", tmp_path)
    _, _, routes, body = deploy.load_settings("dev", provisioning=True)
    assert set(routes) == ({"123"} if separate else {"123", "456"})
    assert body["properties"]["state"] == "Disabled"
    if separate:
        _, _, prod_routes, _ = deploy.load_settings("prod", provisioning=True)
        assert set(prod_routes) == {"456"}
    else:
        assert routes["456"]["environment"] == "prod"
    assert "gold" in routes["123"]["stage_map"].values()
    assert routes["123"]["jobs"]["dev_ingest_combined"] == {
        "group": "combined",
        "pipeline": "dev_pipeline_combined",
        "sources": ["s4", "s5"],
        "layers": ["raw/bronze", "silver", "gold"],
    }
    assert routes["123"]["source_map"]["dev_catalog.gold.combined_gold"] == ["s4", "s5"]
    assert routes["123"]["source_map"]["dev_catalog.bronze.s1"] == ["s1"]
    assert "callback" not in json.dumps(body)


def test_notification_content_has_context_errors_and_dst_aware_sydney_timestamps():
    actions = workflow_resource(app(), {})["properties"]["definition"]["actions"][
        "Allowed_workspace"
    ]["actions"]
    inspect = actions["Inspect_run"]["actions"]
    failed = inspect["Failed_tasks"]["actions"]
    lookup = failed["Notebook_error"]["actions"]["Task_output"]
    assert "get-output?run_id=" in lookup["inputs"]["uri"]
    assert "items('Failed_tasks')?['run_id']" in lookup["inputs"]["uri"]
    event = failed["Classify_task"]["actions"]["Dataset_details"]["actions"]["Append_dataset"]
    assert "item()?['message']" in event["inputs"]["value"]["error_message"]
    assert "source_map" in event["inputs"]["value"]["sources"]
    for key, field in [("Sydney_started", "start_time"), ("Sydney_finished", "end_time")]:
        expression = actions[key]["inputs"]
        assert field in expression
        assert "convertTimeZone" in expression and "AUS Eastern Standard Time" in expression
        assert "1000" in expression and "Unavailable" in expression
    assert "result_state" in inspect["Task_summary"]["inputs"]["select"]
    assert "task_stages" in inspect["Task_summary"]["inputs"]["select"]
    send = actions["Deliver"]["actions"]["Unique_security_group"]["actions"]["Validate_recipients"][
        "actions"
    ]["Send_email"]["inputs"]["body"]["message"]
    for label in ["Job:", "Pipeline:", "Configured sources:", "Sydney", "Run details:"]:
        assert label in send["body"]["content"]
    assert actions["Outcome"]["inputs"] == (
        "@if(equals(triggerBody()?['event_type'], 'jobs.on_failure'), 'FAILED', 'SUCCEEDED')"
    )


def test_degraded_diagnostics_alerts_after_attempting_email_delivery():
    actions = workflow_resource(app(), {})["properties"]["definition"]["actions"][
        "Allowed_workspace"
    ]["actions"]
    check = actions["Check_diagnostics"]
    assert check["runAfter"] == {"Deliver": ["Succeeded"]}
    assert "diagnostic_warnings" in check["expression"]
    assert "Inspect_run" in check["expression"]
    assert check["actions"]["Degraded_diagnostics"]["inputs"]["runStatus"] == "Failed"
