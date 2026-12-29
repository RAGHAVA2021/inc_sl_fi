"""Read-only deployment permission audit. Edit the variables below, then run with Python.

Authenticate Azure CLI AS THE SERVICE PRINCIPAL being checked before running.
No resources, grants, secrets, SQL statements, jobs, or emails are created/executed.
The runtime principal's Databricks access is read through the deployment login: rights it needs,
and rights it must not have (EXCESSIVE).
Exit codes: 0 = checked requirements satisfied; 1 = missing/excessive; 2 = unknown/config/auth error.
"""

from __future__ import annotations

# ruff: noqa: E402 -- Editable configuration intentionally precedes implementation imports.

# ---------------- EDIT THESE VARIABLES ----------------
ENVIRONMENT = "dev"  # dev or prod; --environment can override this.

# Empty strings use config/<environment>.yml or config/notifications.yml.
DEPLOYMENT_CLIENT_ID = ""  # Application/client ID, NOT the Entra object ID.
EXPECTED_TENANT_ID = ""  # Both subscriptions must be accessible in this login's tenant.
RUNTIME_CLIENT_ID = ""

LOGIC_APP_SUBSCRIPTION_ID = ""  # May differ from the Databricks subscription.
LOGIC_APP_RESOURCE_GROUP = ""
LOGIC_APP_NAME = ""
CHECK_NOTIFICATIONS = True  # Audit notification prerequisites even if config.enabled is false.

KEY_VAULT_SUBSCRIPTION_ID = ""  # Empty defaults to Logic App subscription.
KEY_VAULT_RESOURCE_GROUP = ""  # REQUIRED: vault can be outside the Logic App resource group.
KEY_VAULT_NAME = ""
CALLBACK_SECRET_NAME = ""

DATABRICKS_SUBSCRIPTION_ID = ""
DATABRICKS_RESOURCE_GROUP = ""  # REQUIRED for Azure workspace cross-check.
DATABRICKS_WORKSPACE_NAME = ""  # Azure resource name, NOT numeric workspace ID.
DATABRICKS_HOST = ""  # https://adb-....azuredatabricks.net
BUNDLE_ROOT = ""
SQL_WAREHOUSE_ID = ""
CATALOG_NAME = ""  # Existing catalog; CREATE CATALOG is never checked.
STORAGE_CREDENTIAL_NAME = ""
LANDING_EXTERNAL_LOCATION_NAME = ""
STAGING_EXTERNAL_LOCATION_NAME = ""
# Schema names, staging volume name and expected job/pipeline names come from environment YAML.
# Nonempty ID lists override name-based discovery (include all project IDs to check).
JOB_IDS = []
PIPELINE_IDS = []
REPORT_DIRECTORY = "generated"  # Local text + JSON report; no tokens or secret values.
# -----------------------------------------------------

import argparse
import base64
import fnmatch
import json
import re
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse

import requests
import yaml

ROOT = Path(__file__).resolve().parents[1]
ARM = "https://management.azure.com"
DBX_AUDIENCE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"


class AuditError(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class Report:
    def __init__(self):
        self.rows = []

    def add(self, status, area, requirement, evidence):
        self.rows.append(dict(status=status, area=area, requirement=requirement, evidence=evidence))

    def unknown(self, area, requirement, error):
        self.add("UNKNOWN", area, requirement, str(error))

    def save(self, environment, directory):
        counts = Counter(row["status"] for row in self.rows)
        lines = [f"Permission audit: {environment}", datetime.now(timezone.utc).isoformat(), ""]
        for row in self.rows:
            lines.extend(
                [f"[{row['status']}] {row['area']} | {row['requirement']}", f"  {row['evidence']}"]
            )
        lines += [
            "",
            "Summary: " + ", ".join(f"{key}={value}" for key, value in sorted(counts.items())),
        ]
        output = directory / f"permissions-audit.{environment}"
        directory.mkdir(parents=True, exist_ok=True)
        Path(str(output) + ".txt").write_text("\n".join(lines) + "\n")
        Path(str(output) + ".json").write_text(
            json.dumps(
                {"environment": environment, "counts": dict(counts), "checks": self.rows}, indent=2
            )
        )
        print("\n".join(lines))
        print(f"\nReports: {output}.txt and {output}.json")
        return 1 if counts["MISSING"] or counts["EXCESSIVE"] else (2 if counts["UNKNOWN"] else 0)


def configured(value):
    return bool(value) and not re.search(r"<[A-Za-z][A-Za-z0-9_]*>", str(value))


def token_claims(token):
    # Inspect claims only to guard against auditing the wrong logged-in principal.
    # The token is supplied by Azure CLI, never printed; this is not JWT signature validation.
    try:
        part = token.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
    except (IndexError, ValueError, UnicodeDecodeError) as exc:
        raise AuditError("Azure token claims unavailable; cannot confirm audit identity") from exc


class API:
    def __init__(self, client_id, tenant_id):
        self.client_id, self.tenant_id = client_id, tenant_id
        self.tokens = {}
        self.object_id = None

    def token(self, audience):
        if audience not in self.tokens:
            try:
                result = subprocess.run(
                    [
                        "az",
                        "account",
                        "get-access-token",
                        "--resource",
                        audience,
                        "--output",
                        "json",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
            except (OSError, subprocess.TimeoutExpired) as exc:
                raise AuditError(
                    "Azure CLI unavailable or timed out; authenticate as the target principal"
                ) from exc
            if result.returncode:
                raise AuditError(
                    "Azure CLI token acquisition failed; verify service-principal login/tenant"
                )
            token = json.loads(result.stdout)["accessToken"]
            claims = token_claims(token)
            app_id = claims.get("appid") or claims.get("azp")
            if str(app_id).lower() != self.client_id.lower():
                raise AuditError(
                    "STOP: Azure CLI is not logged in as DEPLOYMENT_CLIENT_ID; refusing a misleading audit"
                )
            if self.tenant_id and str(claims.get("tid", "")).lower() != self.tenant_id.lower():
                raise AuditError("STOP: Azure CLI tenant differs from EXPECTED_TENANT_ID")
            self.object_id = claims.get("oid")
            self.tokens[audience] = token
        return self.tokens[audience]

    def get(self, url, *, audience=ARM + "/", params=None):
        try:
            response = requests.get(
                url,
                params=params,
                headers={"Authorization": "Bearer " + self.token(audience)},
                timeout=30,
                allow_redirects=False,
            )
        except requests.RequestException as exc:
            raise AuditError("Network/TLS request failed; verify connectivity") from exc
        if not response.ok or response.is_redirect:
            raise AuditError(
                f"Read API returned HTTP {response.status_code}; no permission conclusion inferred",
                response.status_code,
            )
        try:
            return response.json()
        except ValueError as exc:
            raise AuditError("Read API returned invalid JSON") from exc

    def pages(self, url, key="value", *, audience=ARM + "/", params=None, next_key="nextLink"):
        results, seen = [], set()
        while url:
            marker = (url, json.dumps(params, sort_keys=True))
            if marker in seen:
                raise AuditError("Pagination repeated; result is incomplete")
            seen.add(marker)
            page = self.get(url, audience=audience, params=params)
            results.extend(page.get(key, []))
            link = page.get(next_key)
            if next_key == "next_page_token":
                if not link:
                    break
                params = {**(params or {}), "page_token": link}
            else:
                if link and urlparse(link).netloc != urlparse(url).netloc:
                    raise AuditError("Unexpected pagination host")
                url, params = link, None
        return results


def allowed(rows, action, *, data=False):
    """NotActions subtract within one permission row, not from other role grants."""
    allow_key, deny_key = ("dataActions", "notDataActions") if data else ("actions", "notActions")
    conditional = False

    def matches(pattern):
        return fnmatch.fnmatchcase(action.lower(), pattern.lower())

    for row in rows:
        if any(matches(p) for p in row.get(allow_key, [])) and not any(
            matches(p) for p in row.get(deny_key, [])
        ):
            if row.get("condition"):
                conditional = True
            else:
                return True
    return None if conditional else False


def azure_permissions(api, report, scope, actions, *, data=False):
    try:
        rows = api.pages(
            ARM + scope + "/providers/Microsoft.Authorization/permissions",
            params={"api-version": "2022-04-01"},
        )
        for action in actions:
            result = allowed(rows, action, data=data)
            report.add(
                "ASSIGNED" if result else ("UNKNOWN" if result is None else "MISSING"),
                "Azure " + scope,
                action,
                "Caller permission API: " + json.dumps(rows, sort_keys=True),
            )
    except AuditError as exc:
        # Before initial provisioning, permissions on an absent child may not be queryable.
        # An unconditional parent grant is still evidence of inherited permission.
        inherited = []
        parent = scope
        for parent in ancestor_scopes(scope):
            try:
                inherited = api.pages(
                    ARM + parent + "/providers/Microsoft.Authorization/permissions",
                    params={"api-version": "2022-04-01"},
                )
                if inherited:
                    break
            except AuditError:
                continue
        for action in actions:
            if allowed(inherited, action, data=data) is True:
                report.add(
                    "ASSIGNED",
                    "Azure " + scope,
                    action,
                    f"Inherited from {parent}; child permission metadata unavailable. "
                    + json.dumps(inherited, sort_keys=True),
                )
            else:
                report.unknown("Azure " + scope, action, exc)


def ancestor_scopes(scope):
    while "/providers/" in scope:
        prefix, resource = scope.rsplit("/providers/", 1)
        parts = resource.split("/")
        scope = prefix + "/providers/" + "/".join(parts[:-2]) if len(parts) > 3 else prefix
        yield scope
    if "/resourceGroups/" in scope:
        yield scope.split("/resourceGroups/", 1)[0]


def direct_roles(api, report, scope):
    try:
        assignments = api.pages(
            ARM + scope + "/providers/Microsoft.Authorization/roleAssignments",
            params={"api-version": "2022-04-01", "$filter": "atScope()"},
        )
        direct = [
            row["properties"]
            for row in assignments
            if row["properties"].get("principalId", "").lower() == str(api.object_id).lower()
        ]
        labels = []
        for row in direct:
            role = api.get(ARM + row["roleDefinitionId"], params={"api-version": "2022-04-01"})
            labels.append(
                {
                    "role": role["properties"]["roleName"],
                    "scope": row["scope"],
                    "condition": row.get("condition"),
                }
            )
        report.add(
            "INFO",
            "Azure roles",
            scope,
            json.dumps(labels)
            + "; direct roles only; group grants are covered by caller permissions",
        )
    except AuditError as exc:
        report.unknown("Azure roles", "List direct/inherited role names at " + scope, exc)


def arm_id(subscription, group, provider, name):
    return f"/subscriptions/{subscription}/resourceGroups/{group}/providers/{provider}/{name}"


def check_azure(api, report, s):
    dbx_values = [s[key] for key in ("dbx_subscription", "dbx_group", "dbx_name")]
    if all(configured(value) for value in dbx_values):
        scope = arm_id(*dbx_values[:2], "Microsoft.Databricks/workspaces", dbx_values[2])
        try:
            workspace = api.get(ARM + scope, params={"api-version": "2024-05-01"})
            actual = "https://" + workspace["properties"]["workspaceUrl"].removeprefix("https://")
            report.add(
                "ASSIGNED" if actual.rstrip("/") == s["host"].rstrip("/") else "MISSING",
                "Workspace subscription",
                "Workspace resource matches configured host",
                scope + " -> " + actual,
            )
        except AuditError as exc:
            report.unknown(
                "Workspace subscription",
                "Read workspace ARM metadata (diagnostic, not a data API prerequisite)",
                exc,
            )
    else:
        report.unknown(
            "Workspace subscription",
            "Confirm workspace ARM resource and host",
            "Set DATABRICKS_SUBSCRIPTION_ID, DATABRICKS_RESOURCE_GROUP and DATABRICKS_WORKSPACE_NAME",
        )
    if not CHECK_NOTIFICATIONS:
        report.add("INFO", "Azure", "Notifications", "Skipped by CHECK_NOTIFICATIONS=False")
        return
    if not all(configured(s[key]) for key in ("logic_subscription", "logic_group", "logic_name")):
        report.unknown(
            "Logic App",
            "Azure deployment permissions",
            "Fill Logic App subscription, resource group and app name at the top",
        )
        return
    group = f"/subscriptions/{s['logic_subscription']}/resourceGroups/{s['logic_group']}"
    direct_roles(api, report, group)
    azure_permissions(api, report, group, ["Microsoft.Resources/subscriptions/resourceGroups/read"])
    workflow = group + "/providers/Microsoft.Logic/workflows/" + s["logic_name"]
    azure_permissions(
        api,
        report,
        workflow,
        [
            "Microsoft.Logic/workflows/read",
            "Microsoft.Logic/workflows/write",
            "Microsoft.Logic/workflows/triggers/listCallbackUrl/action",
        ],
    )
    for kind, suffix in [("actionGroups", "-delivery"), ("metricAlerts", "-failed")]:
        scope = group + "/providers/Microsoft.Insights/" + kind + "/" + s["logic_name"] + suffix
        azure_permissions(
            api,
            report,
            scope,
            [f"Microsoft.Insights/{kind}/read", f"Microsoft.Insights/{kind}/write"],
        )
    try:
        api.get(ARM + group, params={"api-version": "2021-04-01"})
        report.add(
            "ASSIGNED",
            "Resource group",
            "Use existing notification group",
            "No subscription-level group-creation permission required",
        )
    except AuditError as exc:
        report.unknown("Resource group", "Existence/read access; if absent CI must create it", exc)
        azure_permissions(
            api,
            report,
            "/subscriptions/" + s["logic_subscription"],
            ["Microsoft.Resources/subscriptions/resourceGroups/write"],
        )
    for subscription, provider in [
        (s["logic_subscription"], "Microsoft.Logic"),
        (s["logic_subscription"], "Microsoft.Insights"),
    ]:
        try:
            state = api.get(
                ARM + f"/subscriptions/{subscription}/providers/{provider}",
                params={"api-version": "2021-04-01"},
            )["registrationState"]
            report.add(
                "ASSIGNED" if state == "Registered" else "MISSING",
                "Azure prerequisite",
                provider + " registered",
                state,
            )
        except AuditError as exc:
            report.unknown("Azure prerequisite", provider + " registration", exc)
    if not all(
        configured(s[key])
        for key in ("vault_subscription", "vault_group", "vault_name", "secret_name")
    ):
        report.unknown(
            "Key Vault",
            "Callback secret write",
            "Fill Key Vault subscription/resource group/name and callback secret name",
        )
        return
    vault_id = arm_id(
        s["vault_subscription"], s["vault_group"], "Microsoft.KeyVault/vaults", s["vault_name"]
    )
    try:
        vault = api.get(ARM + vault_id, params={"api-version": "2023-07-01"})["properties"]
        direct_roles(api, report, vault_id)
        if vault.get("enableRbacAuthorization"):
            azure_permissions(
                api,
                report,
                vault_id + "/secrets/" + s["secret_name"],
                ["Microsoft.KeyVault/vaults/secrets/setSecret/action"],
                data=True,
            )
        else:
            policy = [
                p
                for p in vault.get("accessPolicies", [])
                if p.get("objectId", "").lower() == str(api.object_id).lower()
            ]
            can_set = any(
                "set" in [x.lower() for x in p.get("permissions", {}).get("secrets", [])]
                for p in policy
            )
            report.add(
                "ASSIGNED" if can_set else "UNKNOWN",
                "Key Vault",
                "Secret Set access policy",
                "Direct principal Set policy found"
                if can_set
                else "No direct Set policy; group policies require separate membership verification",
            )
    except AuditError as exc:
        report.unknown("Key Vault", "Read authorization mode and secret-write grants", exc)


class Workspace:
    def __init__(self, api, report, host, client_id):
        self.api, self.report, self.host, self.client_id = api, report, host, client_id
        self.principals = {client_id}
        self.groups_complete = True
        self.admin = False
        self.metastore_admin = None

    def get(self, path, params=None):
        return self.api.get(self.host + path, audience=DBX_AUDIENCE, params=params)

    def pages(self, path, key, params=None):
        return self.api.pages(
            self.host + path, key, audience=DBX_AUDIENCE, params=params, next_key="next_page_token"
        )

    def run_as(self, runtime):
        if runtime.lower() == self.client_id.lower():
            self.report.add(
                "EXCESSIVE",
                "Run as",
                "Separate runtime principal",
                "Runtime and deployment use the same application; configure two service principals",
            )
            return
        try:
            start, seen = 1, set()
            found = False
            while True:
                page = self.get(
                    "/api/2.0/preview/scim/v2/ServicePrincipals",
                    {
                        "filter": "permission eq 'servicePrincipal/use'",
                        "startIndex": start,
                        "count": 100,
                    },
                )
                resources = page.get("Resources", [])
                found |= any(
                    row.get("applicationId", "").lower() == runtime.lower() for row in resources
                )
                total = page.get("totalResults")
                if found or (total is not None and start + len(resources) > total):
                    break
                if not resources or start in seen:
                    raise AuditError("Run-as principal listing was incomplete")
                seen.add(start)
                start += len(resources)
            status = "ASSIGNED" if found else ("UNKNOWN" if self.admin else "MISSING")
            self.report.add(
                status,
                "Run as",
                "Service Principal User on " + runtime,
                "Filtered servicePrincipal/use listing "
                + (
                    "includes target"
                    if found
                    else "does not include target; admin override settings may apply"
                ),
            )
        except AuditError as exc:
            self.report.unknown("Run as", "Service Principal User on " + runtime, exc)

    def identity(self):
        me = self.get("/api/2.0/preview/scim/v2/Me")
        if (me.get("applicationId") or me.get("userName", "")).lower() != self.client_id.lower():
            raise AuditError("Databricks current identity differs from deployment client ID")
        entitlements = self.expand_groups(me)
        self.report.add(
            "ASSIGNED", "Databricks", "Authenticated deployment principal", self.client_id
        )
        if CHECK_NOTIFICATIONS:
            self.report.add(
                "ASSIGNED" if self.admin else ("MISSING" if self.groups_complete else "UNKNOWN"),
                "Databricks",
                "Workspace admin (notification destinations)",
                "Group memberships: " + ", ".join(sorted(self.principals)),
            )
        for entitlement in ("workspace-access", "databricks-sql-access"):
            found = self.admin or entitlement in entitlements
            self.report.add(
                "ASSIGNED" if found else ("MISSING" if self.groups_complete else "UNKNOWN"),
                "Databricks entitlement",
                entitlement,
                ", ".join(sorted(entitlements)) or "No entitlement returned",
            )
        return self.find_metastore()

    def runtime_identity(self):
        """Look up another principal's groups; only the deployment login is authenticated."""
        rows = self.get(
            "/api/2.0/preview/scim/v2/ServicePrincipals",
            {"filter": f'applicationId eq "{self.client_id}"'},
        ).get("Resources", [])
        row = next(
            (r for r in rows if r.get("applicationId", "").lower() == self.client_id.lower()), None
        )
        if row is None:
            raise AuditError("Runtime principal is not visible in this workspace")
        self.expand_groups(row)
        self.principals.add("account users")  # Unity Catalog's group of every account identity.
        self.report.add(
            "EXCESSIVE" if self.admin else ("ASSIGNED" if self.groups_complete else "UNKNOWN"),
            "Runtime identity",
            "Is not a workspace admin",
            "Group memberships: " + ", ".join(sorted(self.principals)),
        )
        return self.find_metastore()

    def expand_groups(self, me):
        self.principals.add(me.get("userName") or me.get("applicationId") or self.client_id)
        entitlements = {row["value"] for row in me.get("entitlements", [])}
        queue = list(me.get("groups", []))
        seen = set()
        while queue:
            item = queue.pop()
            if item.get("display"):
                self.principals.add(item["display"])
            gid = item.get("value")
            if not gid:
                self.groups_complete = False
                continue
            if gid in seen:
                continue
            seen.add(gid)
            try:
                group = self.get("/api/2.0/preview/scim/v2/Groups/" + quote(gid, safe=""))
                self.principals.add(group["displayName"])
                entitlements.update(row["value"] for row in group.get("entitlements", []))
                queue.extend(group.get("groups", []))
            except AuditError:
                self.groups_complete = False
        self.admin = "admins" in self.principals
        return entitlements

    def find_metastore(self):
        try:
            mid = self.get("/api/2.1/unity-catalog/current-metastore-assignment")["metastore_id"]
            owner = self.get("/api/2.1/unity-catalog/metastores/" + mid).get("owner")
            self.metastore_admin = owner in self.principals
            return mid
        except AuditError:
            self.report.unknown(
                "Unity Catalog",
                "Metastore administrator membership",
                "Could not read metastore owner; absence of grants may be inconclusive",
            )
            return None

    def grants(self, kind, name):
        privileges, errors = set(), []
        for principal in sorted(self.principals):
            try:
                assignments = self.pages(
                    "/api/2.1/unity-catalog/effective-permissions/"
                    + kind
                    + "/"
                    + quote(name, safe=""),
                    "privilege_assignments",
                    {"principal": principal, "max_results": 0},
                )
                for assignment in assignments:
                    # principal filter is checked defensively; never count another subject's grants.
                    if assignment.get("principal") in self.principals:
                        privileges.update(p["privilege"] for p in assignment.get("privileges", []))
            except AuditError as exc:
                errors.append(str(exc))
        return privileges, errors

    def uc_excess(self, kind, name, forbidden, *, owner=None):
        privileges, errors = self.grants(kind, name)
        held = privileges & set(forbidden)
        if owner in self.principals:
            held.add("OWNER")
        incomplete = errors or not self.groups_complete
        self.report.add(
            "EXCESSIVE" if held else ("UNKNOWN" if incomplete else "ASSIGNED"),
            f"Runtime UC {kind} {name}",
            "Does not own it or hold " + "/".join(forbidden),
            "Held: " + (", ".join(sorted(held)) or "none") + f"; owner={owner}",
        )

    def uc(self, kind, name, requirements, *, owner=None, parent_owner=False, conditional=False):
        privileges, errors = self.grants(kind, name)
        owns = owner in self.principals
        for need in requirements:
            admin_authority = self.metastore_admin is True and (
                kind in {"metastore", "storage_credential", "external_location"} or need == "MANAGE"
            )
            satisfied = (
                (
                    owns
                    and not (
                        kind in {"catalog", "schema"}
                        and need in {"SELECT", "MODIFY", "READ_VOLUME", "WRITE_VOLUME"}
                    )
                )
                or (parent_owner and need == "MANAGE")
                or admin_authority
                or need in privileges
                or (need != "MANAGE" and "ALL_PRIVILEGES" in privileges)
            )
            status = (
                "ASSIGNED"
                if satisfied
                else (
                    "UNKNOWN"
                    if errors
                    or not self.groups_complete
                    or self.metastore_admin is None
                    or conditional
                    else "MISSING"
                )
            )
            self.report.add(
                status,
                f"UC {kind} {name}",
                need,
                f"Owner={owner}; parent owner={parent_owner}; metastore admin={self.metastore_admin}; grants={','.join(sorted(privileges)) or 'none'}"
                + (
                    "; required only if absent object must be created (absence not proven)"
                    if conditional
                    else ""
                )
                + ("; reads incomplete: " + "; ".join(sorted(set(errors))) if errors else ""),
            )
        return owns

    def acl_levels(self, kind, object_id):
        acl = self.get("/api/2.0/permissions/" + kind + "/" + quote(str(object_id), safe=""))
        levels = set()
        for row in acl.get("access_control_list", []):
            principal = (
                row.get("service_principal_name") or row.get("group_name") or row.get("user_name")
            )
            # Every workspace identity belongs to the built-in "users" group.
            if principal in self.principals or principal == "users":
                levels.update(p["permission_level"] for p in row.get("all_permissions", []))
        return levels

    def acl_excess(self, kind, object_id):
        label = f"{kind}/{object_id}"
        try:
            held = self.acl_levels(kind, object_id) & {"CAN_EDIT", "CAN_MANAGE", "IS_OWNER"}
            self.report.add(
                "EXCESSIVE" if held else ("ASSIGNED" if self.groups_complete else "UNKNOWN"),
                "Runtime ACL",
                label + " cannot be edited or managed",
                "Held: " + (", ".join(sorted(held)) or "none"),
            )
        except AuditError as exc:
            self.report.unknown("Runtime ACL", label + " cannot be edited or managed", exc)

    def acl(self, kind, object_id, accepted):
        label = f"{kind}/{object_id}"
        try:
            levels = self.acl_levels(kind, object_id)
            found = bool(levels & set(accepted)) or (self.admin and kind != "directories")
            self.report.add(
                "ASSIGNED" if found else ("MISSING" if self.groups_complete else "UNKNOWN"),
                "Databricks ACL",
                label + " needs " + "/".join(accepted),
                "Effective ACL levels: "
                + ", ".join(sorted(levels))
                + f"; workspace admin={self.admin}",
            )
        except AuditError as exc:
            self.report.unknown("Databricks ACL", label + " needs " + "/".join(accepted), exc)


def check_uc(w, report, config, metastore_id, s):
    uc = config["unity_catalog"]
    try:
        catalog = w.get("/api/2.1/unity-catalog/catalogs/" + quote(s["catalog"], safe=""))
    except AuditError as exc:
        report.unknown("UC catalog", "Existing catalog must be accessible: " + s["catalog"], exc)
        return
    catalog_owner = w.uc(
        "catalog",
        s["catalog"],
        ["USE_CATALOG", "MANAGE"],
        owner=catalog.get("owner"),
    )
    for layer in ("bronze", "silver", "gold", "control", "views"):
        name = s["catalog"] + "." + uc[layer]
        try:
            schema = w.get("/api/2.1/unity-catalog/schemas/" + quote(name, safe=""))
            needs = ["USE_SCHEMA", "MANAGE"]
            if layer == "control":
                needs += ["CREATE_TABLE"]
            w.uc(
                "schema",
                name,
                sorted(set(needs)),
                owner=schema.get("owner"),
                parent_owner=catalog_owner,
            )
        except AuditError as exc:
            report.unknown("UC schema", name + " existing grants", exc)
            report.add(
                "INFO",
                "UC schema",
                name + " creation",
                "If genuinely absent, CREATE_SCHEMA on catalog allows bootstrap to create it and own it",
            )
            w.uc(
                "catalog",
                s["catalog"],
                ["CREATE_SCHEMA"],
                owner=catalog.get("owner"),
                conditional=True,
            )
    credential_exists = False
    credential_owner = False
    try:
        credential = w.get(
            "/api/2.1/unity-catalog/storage-credentials/" + quote(s["credential"], safe="")
        )
        credential_exists = True
        credential_owner = credential.get("owner") in w.principals or w.metastore_admin is True
        w.uc(
            "storage_credential",
            s["credential"],
            ["CREATE_EXTERNAL_LOCATION"],
            owner=credential.get("owner"),
        )
    except AuditError as exc:
        report.unknown("UC credential", s["credential"] + " access/existence", exc)
    if metastore_id and not credential_exists:
        w.uc("metastore", metastore_id, ["CREATE_STORAGE_CREDENTIAL"], conditional=True)
    if metastore_id and credential_exists and not credential_owner:
        # Required by bootstrap's credential validation even if all locations exist.
        w.uc("metastore", metastore_id, ["CREATE_EXTERNAL_LOCATION"])
    location_objects = {}
    for location in s["locations"]:
        name = location["name"]
        try:
            obj = w.get("/api/2.1/unity-catalog/external-locations/" + quote(name, safe=""))
            location_objects[name] = obj
            needs = ["MANAGE", "READ_FILES"]
            w.uc("external_location", name, needs, owner=obj.get("owner"))
            if location.get("file_events_required"):
                report.add(
                    "ASSIGNED" if obj.get("enable_file_events") else "MISSING",
                    "Storage prerequisite",
                    name + " managed file events",
                    "enable_file_events=" + str(obj.get("enable_file_events")),
                )
        except AuditError as exc:
            report.unknown("UC location", name + " existence/grants", exc)
            if metastore_id:
                w.uc("metastore", metastore_id, ["CREATE_EXTERNAL_LOCATION"], conditional=True)
    for kind, name, needs in [
        ("volume", f"{s['catalog']}.{uc['control']}.{uc['staging_volume']}", ["MANAGE"]),
        ("table", f"{s['catalog']}.{uc['control']}.batches", ["MANAGE"]),
    ]:
        try:
            plural = "volumes" if kind == "volume" else "tables"
            obj = w.get("/api/2.1/unity-catalog/" + plural + "/" + quote(name, safe=""))
            parent = w.get(
                "/api/2.1/unity-catalog/schemas/"
                + quote(f"{s['catalog']}.{uc['control']}", safe="")
            )
            w.uc(
                kind,
                name,
                needs,
                owner=obj.get("owner"),
                parent_owner=catalog_owner or parent.get("owner") in w.principals,
            )
        except AuditError as exc:
            report.unknown("UC " + kind, name + " existing grants", exc)
            if kind == "volume":
                w.uc(
                    "schema",
                    f"{s['catalog']}.{uc['control']}",
                    ["CREATE_VOLUME"],
                    parent_owner=catalog_owner,
                    conditional=True,
                )
                for location in s["locations"]:
                    if not location["read_only"]:
                        w.uc(
                            "external_location",
                            location["name"],
                            ["CREATE_EXTERNAL_VOLUME"],
                            owner=location_objects.get(location["name"], {}).get("owner"),
                            conditional=True,
                        )


def check_runtime(api, report, config, s, object_ids, bundle_root_id):
    """Rights the runtime principal needs, and administrative rights it must not have."""
    w = Workspace(api, report, s["host"], s["runtime"])
    try:
        w.runtime_identity()
    except AuditError as exc:
        report.unknown("Runtime identity", "Workspace assignment/groups", exc)
        return
    if bundle_root_id is None:
        report.unknown("Runtime ACL", "Read-only access to deployed code", "Deploy first")
    else:
        w.acl("directories", bundle_root_id, ["CAN_READ", "CAN_RUN"])
        w.acl_excess("directories", bundle_root_id)
    for object_id in object_ids["pipelines"]:
        w.acl("pipelines", object_id, ["CAN_RUN"])
    for kind, ids in object_ids.items():
        for object_id in ids:
            w.acl_excess(kind, object_id)
    uc, catalog = config["unity_catalog"], s["catalog"]
    schema_needs = ["USE_SCHEMA", "CREATE_TABLE", "CREATE_MATERIALIZED_VIEW", "SELECT", "MODIFY"]
    control = f"{catalog}.{uc['control']}"
    checks = [("catalog", catalog, ["USE_CATALOG"], ["MANAGE", "CREATE_SCHEMA"])]
    checks += [
        ("schema", f"{catalog}.{uc[layer]}", schema_needs, ["MANAGE"])
        for layer in ("bronze", "silver", "gold", "control", "views")
    ]
    checks += [
        (
            "external_location",
            location["name"],
            ["READ_FILES"] + ([] if location["read_only"] else ["WRITE_FILES"]),
            ["MANAGE"] + (["WRITE_FILES"] if location["read_only"] else []),
        )
        for location in s["locations"]
    ]
    checks += [
        (
            "volume",
            f"{control}.{uc['staging_volume']}",
            ["READ_VOLUME", "WRITE_VOLUME"],
            ["MANAGE"],
        ),
        ("table", f"{control}.batches", ["SELECT", "MODIFY"], ["MANAGE"]),
    ]
    paths = {"external_location": "external-locations"}
    for kind, name, needs, forbidden in checks:
        try:
            path = paths.get(kind, kind + "s")
            obj = w.get(f"/api/2.1/unity-catalog/{path}/" + quote(name, safe=""))
        except AuditError as exc:
            report.unknown("Runtime UC " + kind, name, exc)
            continue
        w.uc(kind, name, needs, owner=obj.get("owner"))
        w.uc_excess(kind, name, forbidden, owner=obj.get("owner"))


def check_workspace(api, report, config, s):
    w = Workspace(api, report, s["host"], s["client"])
    try:
        metastore_id = w.identity()
    except AuditError as exc:
        report.unknown("Databricks", "Workspace authentication/identity", exc)
        return
    if configured(s["warehouse"]):
        w.acl("warehouses", s["warehouse"], ["CAN_USE", "CAN_MANAGE", "IS_OWNER"])
    else:
        report.unknown("Databricks", "Bootstrap SQL warehouse CAN_USE", "Set SQL_WAREHOUSE_ID")
    path = s["bundle_root"].rstrip("/")
    bundle_root_id = None
    object_ids = {"jobs": [], "pipelines": []}
    while path:
        try:
            directory = w.get("/api/2.0/workspace/get-status", {"path": path})
            w.acl("directories", directory["object_id"], ["CAN_MANAGE"])
            if path != s["bundle_root"].rstrip("/"):
                report.add(
                    "INFO",
                    "Bundle root",
                    s["bundle_root"],
                    "Not visible/found; checked nearest visible ancestor " + path,
                )
            else:
                bundle_root_id = directory["object_id"]
            break
        except AuditError as exc:
            if exc.status != 404:
                report.unknown("Bundle root", "Manage " + path, exc)
                break
            path = path.rsplit("/", 1)[0]
    if not path:
        report.unknown(
            "Bundle root", s["bundle_root"], "No visible ancestor to verify creation permission"
        )
    w.run_as(s["runtime"])
    for kind, supplied, names, endpoint, key in [
        (
            "jobs",
            JOB_IDS,
            {g["job_name"] for g in config["processing_groups"]}
            | {config["operations"]["views_job_name"], config["operations"]["health_job_name"]},
            "/api/2.2/jobs/list",
            "jobs",
        ),
        (
            "pipelines",
            PIPELINE_IDS,
            {g["pipeline_name"] for g in config["processing_groups"]},
            "/api/2.0/pipelines",
            "statuses",
        ),
    ]:
        if supplied:
            for object_id in supplied:
                w.acl(kind, object_id, ["CAN_MANAGE", "IS_OWNER"])
            object_ids[kind] = [str(value) for value in supplied]
            continue
        try:
            entries = w.pages(endpoint, key)
            ids = {str(value) for value in supplied}
            found_names = set()
            for item in entries:
                name = item.get("settings", {}).get("name") if kind == "jobs" else item.get("name")
                if name in names:
                    found_names.add(name)
                    ids.add(str(item["job_id" if kind == "jobs" else "pipeline_id"]))
            object_ids[kind] = sorted(ids)
            for object_id in sorted(ids):
                w.acl(kind, object_id, ["CAN_MANAGE", "IS_OWNER"])
            if names - found_names:
                report.unknown(
                    "Databricks " + kind,
                    "Expected resources not returned by list API",
                    ", ".join(sorted(names - found_names))
                    + "; may be absent or invisible; create permission is not write-tested",
                )
        except AuditError as exc:
            report.unknown("Databricks " + kind, "List/manage deployed resources", exc)
    check_uc(w, report, config, metastore_id, s)
    if s["runtime"].lower() != s["client"].lower():
        check_runtime(api, report, config, s, object_ids, bundle_root_id)


def settings(environment):
    config = yaml.safe_load((ROOT / f"config/{environment}.yml").read_text())
    notifications = yaml.safe_load((ROOT / "config/notifications.yml").read_text())
    app = notifications["apps"][notifications["environments"][environment]["app"]]
    uc, auth = config["unity_catalog"], config["auth"]
    s = {
        "client": DEPLOYMENT_CLIENT_ID or auth["deployment_client_id"],
        "runtime": RUNTIME_CLIENT_ID or auth["runtime_client_id"],
        "tenant": EXPECTED_TENANT_ID or auth["tenant_id"],
        "logic_subscription": LOGIC_APP_SUBSCRIPTION_ID or app["subscription_id"],
        "logic_group": LOGIC_APP_RESOURCE_GROUP or app["resource_group"],
        "logic_name": LOGIC_APP_NAME or app["logic_app_name"],
        "vault_group": KEY_VAULT_RESOURCE_GROUP,
        "vault_name": KEY_VAULT_NAME or app["key_vault_name"],
        "secret_name": CALLBACK_SECRET_NAME or app["callback_secret_name"],
        "dbx_subscription": DATABRICKS_SUBSCRIPTION_ID or auth["subscription_id"],
        "dbx_group": DATABRICKS_RESOURCE_GROUP,
        "dbx_name": DATABRICKS_WORKSPACE_NAME,
        "host": (DATABRICKS_HOST or config["workspace"]["host"]).rstrip("/"),
        "bundle_root": BUNDLE_ROOT or config["workspace"]["root_path"],
        "warehouse": SQL_WAREHOUSE_ID or config["operations"]["bootstrap_warehouse_id"],
        "catalog": CATALOG_NAME or uc["catalog"],
        "credential": STORAGE_CREDENTIAL_NAME or uc["storage_credential"],
        "locations": [dict(loc) for loc in uc["external_locations"]],
    }
    s["vault_subscription"] = KEY_VAULT_SUBSCRIPTION_ID or s["logic_subscription"]
    for location in s["locations"]:
        override = (
            LANDING_EXTERNAL_LOCATION_NAME
            if location["read_only"]
            else STAGING_EXTERNAL_LOCATION_NAME
        )
        if override:
            location["name"] = override
    return config, s


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", choices=["dev", "prod"], default=ENVIRONMENT)
    args = parser.parse_args()
    report = Report()
    try:
        config, s = settings(args.environment)
        for key in ("client", "runtime", "tenant", "host", "catalog", "credential"):
            if not configured(s[key]):
                raise AuditError(f"Set {key} in the variables at the top or the environment YAML")
        if not re.fullmatch(r"https://[A-Za-z0-9.-]+\.azuredatabricks\.net", s["host"]):
            raise AuditError("Use an HTTPS Azure Databricks workspace host without a URL path")
        api = API(s["client"], s["tenant"])
        api.token(ARM + "/")  # Identity guard before any permission checks.
        report.add(
            "ASSIGNED",
            "Azure identity",
            "Logged in as target service principal",
            s["client"] + "; object ID=" + str(api.object_id),
        )
        check_azure(api, report, s)
        check_workspace(api, report, config, s)
        report.add(
            "INFO",
            "Scope",
            "Read-only audit limitations",
            "No write probes. Azure Policy, deny assignments, PIM activation, networking, serverless availability and real OIDC execution can still prevent deployment. Roles listed are active/readable grants only.",
        )
        report.add(
            "INFO",
            "Other identities",
            "Storage / Logic App managed identity / one-time Graph admin",
            "These are different principals, not deployment-SP requirements. This script does not grant permissions, read secret values or verify email delivery/mailbox scoping.",
        )
        report.add(
            "INFO",
            "Federation",
            "GitHub OIDC trust and real environment execution",
            "Current Azure login verified; federated-credential configuration and CI execution need a separate identity-admin/CI check",
        )
    except (AuditError, OSError, KeyError, ValueError) as exc:
        report.unknown(
            "Audit setup",
            "Complete permission audit",
            str(exc)
            if isinstance(exc, AuditError)
            else type(exc).__name__ + "; check variables/configuration",
        )
    directory = Path(REPORT_DIRECTORY)
    if not directory.is_absolute():
        directory = ROOT / directory
    return report.save(args.environment, directory)


if __name__ == "__main__":
    sys.exit(main())
