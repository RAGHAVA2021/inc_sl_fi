import base64
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "check_permissions", ROOT / "scripts/check_permissions.py"
)
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)


def token(app="target", tenant="tenant"):
    payload = (
        base64.urlsafe_b64encode(
            json.dumps({"appid": app, "tid": tenant, "oid": "object"}).encode()
        )
        .decode()
        .rstrip("=")
    )
    return "header." + payload + ".signature"


def test_azure_role_exclusions_apply_per_role_and_actions_are_case_insensitive():
    rows = [
        {"actions": ["Microsoft.Logic/*"], "notActions": ["*/write"]},
        {"actions": ["Microsoft.Logic/workflows/write"]},
    ]
    assert audit.allowed(rows[:1], "Microsoft.Logic/workflows/write") is False
    assert audit.allowed(rows, "MICROSOFT.LOGIC/WORKFLOWS/WRITE") is True
    assert audit.allowed(rows, "Microsoft.Insights/actionGroups/write") is False


def test_data_actions_are_distinct_and_conditional_roles_are_inconclusive():
    action = "Microsoft.KeyVault/vaults/secrets/setSecret/action"
    assert audit.allowed([{"actions": ["*"]}], action, data=True) is False
    assert (
        audit.allowed([{"dataActions": ["*"], "notDataActions": [action]}], action, data=True)
        is False
    )
    assert (
        audit.allowed([{"dataActions": [action], "condition": "ABAC"}], action, data=True) is None
    )


@pytest.mark.parametrize("app,tenant", [("another-app", "tenant"), ("target", "another-tenant")])
def test_wrong_login_is_rejected_before_any_http_call(monkeypatch, app, tenant):
    monkeypatch.setattr(
        audit.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(
            returncode=0, stdout=json.dumps({"accessToken": token(app, tenant)})
        ),
    )
    get = MagicMock()
    monkeypatch.setattr(audit.requests, "get", get)
    with pytest.raises(audit.AuditError, match="STOP"):
        audit.API("target", "tenant").get(audit.ARM + "/subscriptions/example")
    get.assert_not_called()


def test_matching_login_uses_only_get_and_never_passes_a_subscription_switch(monkeypatch):
    run = MagicMock(
        return_value=SimpleNamespace(returncode=0, stdout=json.dumps({"accessToken": token()}))
    )
    monkeypatch.setattr(audit.subprocess, "run", run)
    response = SimpleNamespace(ok=True, is_redirect=False, json=lambda: {"value": []})
    get = MagicMock(return_value=response)
    monkeypatch.setattr(audit.requests, "get", get)
    api = audit.API("target", "tenant")
    api.get(audit.ARM + "/subscriptions/logic-sub")
    api.get(audit.ARM + "/subscriptions/workspace-sub")
    assert run.call_count == 1
    assert "--subscription" not in run.call_args.args[0]
    assert "set" not in run.call_args.args[0]
    assert get.call_count == 2
    assert get.call_args.kwargs["allow_redirects"] is False


def test_empty_page_with_a_continuation_token_is_not_end_of_results(monkeypatch):
    api = audit.API("target", "tenant")
    get = MagicMock(
        side_effect=[
            {"privilege_assignments": [], "next_page_token": "next"},
            {"privilege_assignments": [{"principal": "target"}]},
        ]
    )
    monkeypatch.setattr(api, "get", get)
    assert api.pages(
        "https://example/api", "privilege_assignments", next_key="next_page_token"
    ) == [{"principal": "target"}]
    assert get.call_args.kwargs["params"]["page_token"] == "next"


def test_pagination_does_not_send_bearer_to_another_host(monkeypatch):
    api = audit.API("target", "tenant")
    monkeypatch.setattr(
        api, "get", lambda *a, **k: {"value": [], "nextLink": "https://another.example/page"}
    )
    with pytest.raises(audit.AuditError, match="pagination host"):
        api.pages("https://management.azure.com/start")


def test_unreadable_azure_permissions_are_unknown_not_missing():
    api = MagicMock()
    api.pages.side_effect = audit.AuditError("HTTP 403", 403)
    report = audit.Report()
    audit.azure_permissions(
        api,
        report,
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Logic/workflows/app",
        ["Microsoft.Logic/workflows/write"],
    )
    assert [row["status"] for row in report.rows] == ["UNKNOWN"]


def test_secret_scope_falls_back_to_vault_grants_before_resource_group():
    api = MagicMock()
    # The first parent is the vault, preserving vault-scoped data role assignments.
    scope = "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.KeyVault/vaults/vault/secrets/callback"
    assert list(audit.ancestor_scopes(scope)) == [
        "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.KeyVault/vaults/vault",
        "/subscriptions/sub/resourceGroups/rg",
        "/subscriptions/sub",
    ]
    action = "Microsoft.KeyVault/vaults/secrets/setSecret/action"
    api.pages.side_effect = [audit.AuditError("not found", 404), [{"dataActions": [action]}]]
    report = audit.Report()
    audit.azure_permissions(api, report, scope, [action], data=True)
    assert report.rows[0]["status"] == "ASSIGNED"
    assert (
        "/vaults/vault/providers/Microsoft.Authorization/permissions" in api.pages.call_args.args[0]
    )


def workspace():
    report = audit.Report()
    w = audit.Workspace(MagicMock(), report, "https://example.azuredatabricks.net", "target")
    w.metastore_admin = False
    return w, report


def test_group_uc_grants_count_but_another_principals_grants_do_not(monkeypatch):
    w, report = workspace()
    w.principals.add("deployment-team")

    def pages(path, key, params):
        return [
            {"principal": params["principal"], "privileges": [{"privilege": "USE_CATALOG"}]},
            {"principal": "someone-else", "privileges": [{"privilege": "MANAGE"}]},
        ]

    monkeypatch.setattr(w, "pages", pages)
    w.uc("catalog", "existing", ["USE_CATALOG", "MANAGE"])
    assert [row["status"] for row in report.rows] == ["ASSIGNED", "MISSING"]


def test_metastore_admin_does_not_implicitly_get_table_data_access(monkeypatch):
    w, report = workspace()
    w.metastore_admin = True
    monkeypatch.setattr(w, "pages", lambda *a, **k: [])
    w.uc("table", "catalog.schema.table", ["MANAGE", "SELECT"])
    assert [row["status"] for row in report.rows] == ["ASSIGNED", "MISSING"]


def test_parent_ownership_only_supplies_child_management_authority(monkeypatch):
    w, report = workspace()
    monkeypatch.setattr(w, "pages", lambda *a, **k: [])
    w.uc("table", "catalog.schema.table", ["MANAGE", "SELECT"], parent_owner=True)
    assert [row["status"] for row in report.rows] == ["ASSIGNED", "MISSING"]


def test_all_privileges_does_not_imply_manage_and_incomplete_groups_are_unknown(monkeypatch):
    w, report = workspace()
    monkeypatch.setattr(
        w,
        "pages",
        lambda *a, **k: [{"principal": "target", "privileges": [{"privilege": "ALL_PRIVILEGES"}]}],
    )
    w.groups_complete = False
    w.uc("schema", "catalog.schema", ["CREATE_TABLE", "MANAGE"])
    assert [row["status"] for row in report.rows] == ["ASSIGNED", "UNKNOWN"]


def test_creation_only_privilege_is_not_reported_missing_when_absence_is_unproven(monkeypatch):
    w, report = workspace()
    monkeypatch.setattr(w, "pages", lambda *a, **k: [])
    w.uc("catalog", "existing", ["CREATE_SCHEMA"], conditional=True)
    assert report.rows[0]["status"] == "UNKNOWN"


def test_run_as_checks_all_filtered_scim_pages(monkeypatch):
    w, report = workspace()
    get = MagicMock(
        side_effect=[
            {"Resources": [{"applicationId": "other"}], "totalResults": 2},
            {"Resources": [{"applicationId": "runtime"}], "totalResults": 2},
        ]
    )
    monkeypatch.setattr(w, "get", get)
    w.run_as("runtime")
    assert report.rows[0]["status"] == "ASSIGNED"
    assert get.call_args.args[1]["startIndex"] == 2
    assert get.call_args.args[1]["filter"] == "permission eq 'servicePrincipal/use'"


def test_runtime_owner_manager_or_admin_is_excessive(monkeypatch):
    w, report = workspace()
    grants = [{"principal": "target", "privileges": [{"privilege": "MANAGE"}]}]
    monkeypatch.setattr(w, "pages", lambda *a, **k: grants)
    w.uc_excess("schema", "catalog.schema", ["MANAGE"], owner="another")
    grants.clear()
    w.uc_excess("schema", "catalog.schema", ["MANAGE"], owner="target")
    w.uc_excess("schema", "catalog.schema", ["MANAGE"], owner="another")
    assert [row["status"] for row in report.rows] == ["EXCESSIVE", "EXCESSIVE", "ASSIGNED"]


def test_shared_folder_access_through_users_group_is_excessive(monkeypatch):
    w, report = workspace()
    entry = {"group_name": "users", "all_permissions": [{"permission_level": "CAN_MANAGE"}]}
    monkeypatch.setattr(w, "get", lambda path: {"access_control_list": [entry]})
    w.acl_excess("directories", 7)
    assert report.rows[0]["status"] == "EXCESSIVE"


def test_same_deployment_and_runtime_application_is_excessive():
    w, report = workspace()
    w.run_as(w.client_id.upper())
    assert [row["status"] for row in report.rows] == ["EXCESSIVE"]


def test_cross_subscription_settings_remain_independent(monkeypatch):
    monkeypatch.setattr(audit, "LOGIC_APP_SUBSCRIPTION_ID", "logic-sub")
    monkeypatch.setattr(audit, "DATABRICKS_SUBSCRIPTION_ID", "workspace-sub")
    monkeypatch.setattr(audit, "KEY_VAULT_SUBSCRIPTION_ID", "vault-sub")
    _, settings = audit.settings("dev")
    assert settings["logic_subscription"] == "logic-sub"
    assert settings["dbx_subscription"] == "workspace-sub"
    assert settings["vault_subscription"] == "vault-sub"


def runtime_grants(url):
    kind = url.split("/effective-permissions/")[1].split("/")[0]
    if url.endswith("dev_ingestion_landing"):
        return ["READ_FILES"]
    return {
        "catalog": ["USE_CATALOG"],
        "schema": ["USE_SCHEMA", "CREATE_TABLE", "CREATE_MATERIALIZED_VIEW", "SELECT", "MODIFY"],
        "external_location": ["READ_FILES", "WRITE_FILES"],
        "volume": ["READ_VOLUME", "WRITE_VOLUME"],
        "table": ["SELECT", "MODIFY"],
    }.get(kind, [])


@pytest.mark.parametrize("runtime_level", ["CAN_RUN", "CAN_MANAGE", "CAN_VIEW"])
def test_complete_read_only_audit_with_separate_subscriptions(config, runtime_level):
    class Cloud:
        object_id = "object"

        def get(self, url, **kwargs):
            if "Microsoft.Databricks/workspaces/" in url:
                return {"properties": {"workspaceUrl": "example.azuredatabricks.net"}}
            if "Microsoft.KeyVault/vaults/" in url:
                return {"properties": {"enableRbacAuthorization": True}}
            if "/providers/Microsoft.Logic" in url or "/providers/Microsoft.Insights" in url:
                return {"registrationState": "Registered"}
            if url.startswith(audit.ARM):
                return {}
            if url.endswith("/Me"):
                return {"userName": "deploy", "groups": [{"value": "1", "display": "admins"}]}
            if "/Groups/" in url:
                return {"displayName": "admins"}
            if url.endswith("current-metastore-assignment"):
                return {"metastore_id": "meta"}
            if "/metastores/" in url:
                return {"owner": "another-admin"}
            if "/permissions/" in url:
                return {
                    "access_control_list": [
                        {
                            "service_principal_name": "deploy",
                            "all_permissions": [{"permission_level": "CAN_MANAGE"}],
                        },
                        {
                            "service_principal_name": "runtime",
                            "all_permissions": [{"permission_level": runtime_level}],
                        },
                    ]
                }
            if "/workspace/get-status" in url:
                return {"object_id": 7}
            if "/ServicePrincipals" in url:
                return {"Resources": [{"applicationId": "runtime"}], "totalResults": 1}
            return {"owner": "deploy", "enable_file_events": True}

        def pages(self, url, key="value", **kwargs):
            if "/Microsoft.Authorization/permissions" in url:
                return [{"actions": ["*"], "dataActions": ["*"]}]
            if "/effective-permissions/" in url and kwargs["params"]["principal"] == "runtime":
                return [
                    {
                        "principal": "runtime",
                        "privileges": [{"privilege": p} for p in runtime_grants(url)],
                    }
                ]
            if "/roleAssignments" in url or "/effective-permissions/" in url:
                return []
            if "/jobs/list" in url:
                names = [group["job_name"] for group in config["processing_groups"]] + [
                    config["operations"]["views_job_name"],
                    config["operations"]["health_job_name"],
                ]
                return [{"job_id": i, "settings": {"name": name}} for i, name in enumerate(names)]
            if url.endswith("/pipelines"):
                return [
                    {"pipeline_id": i, "name": group["pipeline_name"]}
                    for i, group in enumerate(config["processing_groups"])
                ]
            raise AssertionError("Unexpected read")

    settings = {
        "dbx_subscription": "workspace-sub",
        "dbx_group": "workspace-rg",
        "dbx_name": "workspace",
        "logic_subscription": "logic-sub",
        "logic_group": "logic-rg",
        "logic_name": "logic-app",
        "vault_subscription": "vault-sub",
        "vault_group": "vault-rg",
        "vault_name": "vault",
        "secret_name": "callback",
        "host": config["workspace"]["host"],
        "client": "deploy",
        "runtime": "runtime",
        "warehouse": "warehouse",
        "bundle_root": config["workspace"]["root_path"],
        "catalog": config["unity_catalog"]["catalog"],
        "credential": config["unity_catalog"]["storage_credential"],
        "locations": config["unity_catalog"]["external_locations"],
    }
    report = audit.Report()
    audit.check_azure(Cloud(), report, settings)
    audit.check_workspace(Cloud(), report, config, settings)
    assert len(report.rows) > 25
    problems = [row for row in report.rows if row["status"] not in {"ASSIGNED", "INFO"}]
    if runtime_level == "CAN_RUN":
        assert not problems
    elif runtime_level == "CAN_MANAGE":
        assert {row["status"] for row in problems} == {"EXCESSIVE", "MISSING"}
        excessive = [row["requirement"] for row in problems if row["status"] == "EXCESSIVE"]
        for kind in ["directories/", "jobs/", "pipelines/"]:
            assert any(requirement.startswith(kind) for requirement in excessive)
    else:
        assert {row["status"] for row in problems} == {"MISSING"}
    assert not [row for row in report.rows if row["requirement"] == "CREATE_CATALOG"]


@pytest.mark.parametrize(
    "statuses,exit_code",
    [
        (["ASSIGNED"], 0),
        (["MISSING", "UNKNOWN"], 1),
        (["EXCESSIVE", "ASSIGNED"], 1),
        (["UNKNOWN"], 2),
    ],
)
def test_report_has_readable_and_machine_readable_results(tmp_path, capsys, statuses, exit_code):
    report = audit.Report()
    for status in statuses:
        report.add(status, "Azure", "required action", "role/scope evidence")
    assert report.save("dev", tmp_path) == exit_code
    payload = json.loads((tmp_path / "permissions-audit.dev.json").read_text())
    assert len(payload["checks"]) == len(statuses)
    assert "required action" in (tmp_path / "permissions-audit.dev.txt").read_text()
    assert "Summary:" in capsys.readouterr().out
