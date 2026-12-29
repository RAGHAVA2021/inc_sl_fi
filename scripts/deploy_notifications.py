"""Idempotent Logic App + monitor + Key Vault callback + Databricks destination deployment.

Uses Azure CLI's existing OIDC service-principal login. Never prints a callback URL/token.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import quote

import requests
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ingestion.config import placeholder_paths  # noqa: E402
from ingestion.logic_app import workflow_resource  # noqa: E402

MANAGED_BY = "inc-sl-file-ingestion-notifications"


class AzureAPI:
    def __init__(self, subscription):
        self.subscription = subscription
        self.tokens = {}

    def call(
        self, method, url, *, body=None, resource="https://management.azure.com/", missing_ok=False
    ):
        if resource not in self.tokens:
            result = subprocess.run(
                [
                    "az",
                    "account",
                    "get-access-token",
                    "--subscription",
                    self.subscription,
                    "--resource",
                    resource,
                    "--output",
                    "json",
                ],
                capture_output=True,
                text=True,
            )
            if result.returncode:
                raise RuntimeError(
                    "Azure token acquisition failed; check the CI service-principal OIDC login and permissions"
                )
            self.tokens[resource] = json.loads(result.stdout)["accessToken"]
        response = requests.request(
            method,
            url,
            json=body,
            timeout=60,
            headers={"Authorization": "Bearer " + self.tokens[resource]},
        )
        if missing_ok and response.status_code == 404:
            return None
        if not response.ok:
            # Deliberately omit response bodies/URLs, which can contain signed endpoint secrets.
            raise RuntimeError(
                f"Azure/Graph {method} request failed with HTTP {response.status_code}"
            )
        return response.json() if response.content else {}


def load_settings(environment, *, provisioning=False):
    settings = yaml.safe_load((ROOT / "config/notifications.yml").read_text())
    if not settings["enabled"]:
        return settings, None, None, None
    app_key = settings["environments"][environment]["app"]
    app = settings["apps"][app_key]
    if list(placeholder_paths(app)):
        raise ValueError(
            "Complete the selected app's subscription/resource group, sender, security-group name, Key Vault, and monitoring emails"
        )
    if not 1 <= app["max_recipients"] <= 500:
        raise ValueError("max_recipients must be between 1 and 500")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", app["logic_app_name"]):
        raise ValueError("Use a simple Azure workflow name of at most 80 characters")
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9-]{1,22}[A-Za-z0-9]", app["key_vault_name"]):
        raise ValueError("Use an existing Azure Key Vault name, not a URL")
    if "@" not in app["sender_mailbox"]:
        raise ValueError("sender_mailbox must be the approved sender mailbox address")
    if not app["monitoring_emails"] or any(
        "@" not in address for address in app["monitoring_emails"]
    ):
        raise ValueError(
            "Provide independent SMTP addresses for Logic App delivery-failure monitoring"
        )
    routes = {}
    for env, binding in settings["environments"].items():
        if binding["app"] != app_key:
            continue
        workspace_id = str(binding["workspace_id"])
        if not workspace_id.isdigit() or workspace_id in routes:
            raise ValueError(
                "Supply distinct numeric workspace IDs for environments sharing an app"
            )
        config = yaml.safe_load((ROOT / f"config/{env}.yml").read_text())
        uc = config["unity_catalog"]
        required = {
            "host": config["workspace"]["host"],
            "uc": uc,
            "groups": config["processing_groups"],
            "binding": binding,
        }
        # Stage mapping needs identifiers, not transformation assertions or trigger URLs.
        stage_map, source_map, jobs = {}, {}, {}
        for group in config["processing_groups"]:
            jobs[group["job_name"]] = {
                "group": group["id"],
                "sources": group["sources"],
                "pipeline": group["pipeline_name"],
                "layers": ["raw/bronze", "silver"] + (["gold"] if group["gold_enabled"] else []),
            }
            for sid in group["sources"]:
                for layer, label in [("bronze", "raw/bronze"), ("silver", "silver")]:
                    dataset = f"{uc['catalog']}.{uc[layer]}.{sid}"
                    stage_map[dataset] = label
                    source_map[dataset] = [sid]
                stage_map[f"{sid}_changes"] = "silver"
                stage_map[f"{uc['catalog']}.{uc['bronze']}.{sid}_changes"] = "silver"
                source_map[f"{sid}_changes"] = [sid]
                source_map[f"{uc['catalog']}.{uc['bronze']}.{sid}_changes"] = [sid]
            if group["gold_enabled"]:
                dataset = f"{uc['catalog']}.{uc['gold']}.{group['gold']['table']}"
                stage_map[dataset] = "gold"
                source_map[dataset] = group["sources"]
        for key, label in [("views_job_name", "views"), ("health_job_name", "health")]:
            jobs[config["operations"][key]] = {
                "group": label,
                "sources": sorted(config["source_paths"]),
                "pipeline": "Not applicable",
                "layers": [label],
            }
        route = {
            "environment": env,
            "host": required["host"],
            "stage_map": stage_map,
            "source_map": source_map,
            "jobs": jobs,
        }
        if list(placeholder_paths(route)) or not re.fullmatch(
            r"https://[A-Za-z0-9.-]+\.azuredatabricks\.net", route["host"]
        ):
            raise ValueError(
                "Complete actual Azure workspace hosts and catalog/schema values for all environments sharing the app"
            )
        routes[workspace_id] = route
    body = workflow_resource(app, routes)
    body["properties"]["state"] = (
        "Enabled" if app["permissions_confirmed"] and not provisioning else "Disabled"
    )
    digest = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
    body["tags"] = {"managed-by": MANAGED_BY, "configuration-sha256": digest}
    return settings, app, routes, body


def ensure_owned(api, url, desired, *, update=False):
    existing = api.call("GET", url, missing_ok=True)
    if existing:
        if existing.get("tags", {}).get("managed-by") != MANAGED_BY:
            raise ValueError(
                "Existing Azure resource is not managed by this project; choose another name"
            )
        if existing.get("tags", {}).get("configuration-sha256") == desired["tags"].get(
            "configuration-sha256"
        ):
            return existing
        if not update:
            raise ValueError(
                "Existing notification infrastructure differs; review config and rerun with --update"
            )
        desired["tags"] = {**existing.get("tags", {}), **desired["tags"]}
    return api.call("PUT", url, body=desired)


def deploy_monitors(api, app, workflow_id, *, update):
    base = f"https://management.azure.com/subscriptions/{quote(app['subscription_id'], safe='')}/resourceGroups/{quote(app['resource_group'], safe='')}"
    group_id = (
        base.removeprefix("https://management.azure.com")
        + "/providers/Microsoft.Insights/actionGroups/"
        + app["logic_app_name"]
        + "-delivery"
    )
    action = {
        "location": "global",
        "tags": {"managed-by": MANAGED_BY},
        "properties": {
            "groupShortName": "ingestmail",
            "enabled": True,
            "emailReceivers": [
                {"name": f"operator-{index}", "emailAddress": address, "useCommonAlertSchema": True}
                for index, address in enumerate(app["monitoring_emails"])
            ],
        },
    }
    alert = {
        "location": "global",
        "tags": {"managed-by": MANAGED_BY},
        "properties": {
            "description": "Logic App failed to resolve recipients, inspect a run, or submit notification email",
            "severity": 2,
            "enabled": True,
            "scopes": [workflow_id],
            "evaluationFrequency": "PT1M",
            "windowSize": "PT5M",
            "criteria": {
                "odata.type": "Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria",
                "allOf": [
                    {
                        "name": "FailedNotifications",
                        "metricNamespace": "Microsoft.Logic/workflows",
                        "metricName": "RunsFailed",
                        "operator": "GreaterThan",
                        "threshold": 0,
                        "timeAggregation": "Total",
                        "criterionType": "StaticThresholdCriterion",
                    }
                ],
            },
            "actions": [{"actionGroupId": group_id}],
            "autoMitigate": True,
        },
    }
    for url, payload in [
        ("https://management.azure.com" + group_id + "?api-version=2023-01-01", action),
        (
            base
            + "/providers/Microsoft.Insights/metricAlerts/"
            + app["logic_app_name"]
            + "-failed?api-version=2018-03-01",
            alert,
        ),
    ]:
        payload["tags"]["configuration-sha256"] = hashlib.sha256(
            json.dumps(payload, sort_keys=True).encode()
        ).hexdigest()
        ensure_owned(api, url, payload, update=update)


def destination(client, name, callback, *, update=False):
    from databricks.sdk.service.settings import Config, GenericWebhookConfig

    matches = [
        item for item in client.notification_destinations.list() if item.display_name == name
    ]
    if len(matches) > 1:
        raise ValueError("Notification destination display name is ambiguous")
    config = Config(generic_webhook=GenericWebhookConfig(url=callback))
    if matches:
        current = client.notification_destinations.get(matches[0].id)
        if not current.config or not current.config.generic_webhook:
            raise ValueError("Existing notification destination is not a generic webhook")
        if update:
            client.notification_destinations.update(current.id, display_name=name, config=config)
        return current.id
    return client.notification_destinations.create(display_name=name, config=config).id


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", required=True, choices=["dev", "prod"])
    parser.add_argument(
        "--plan", action="store_true", help="Write a local ARM resource preview; no Azure calls"
    )
    parser.add_argument(
        "--provision-only",
        action="store_true",
        help="Create disabled app identity before administrator permission setup",
    )
    parser.add_argument(
        "--update",
        action="store_true",
        help="Apply reviewed changes to resources already owned by this project",
    )
    args = parser.parse_args()
    settings, app, routes, body = load_settings(args.environment, provisioning=args.provision_only)
    if app is None:
        print(
            "Logic App notifications disabled in config/notifications.yml; existing email fallback retained."
        )
        return
    if args.plan:
        output = ROOT / "generated" / f"logic-app.{args.environment}.json"
        output.parent.mkdir(exist_ok=True)
        output.write_text(json.dumps(body, indent=2))
        print(f"Local resource preview: {output}; no Azure resources changed.")
        return
    api = AzureAPI(app["subscription_id"])
    resource_group = f"/subscriptions/{quote(app['subscription_id'], safe='')}/resourceGroups/{quote(app['resource_group'], safe='')}"
    group_url = "https://management.azure.com" + resource_group + "?api-version=2021-04-01"
    if api.call("GET", group_url, missing_ok=True) is None:
        api.call("PUT", group_url, body={"location": app["location"]})
    workflow_id = (
        resource_group
        + "/providers/Microsoft.Logic/workflows/"
        + quote(app["logic_app_name"], safe="")
    )
    url = "https://management.azure.com" + workflow_id + "?api-version=2019-05-01"
    resource = ensure_owned(api, url, body, update=args.update)
    identity_id = resource.get("identity", {}).get("principalId")
    if not identity_id:
        resource = api.call("GET", url)
        identity_id = resource["identity"]["principalId"]
    deploy_monitors(api, app, workflow_id, update=args.update)
    print(f"Logic App managed identity object ID: {identity_id}")
    if args.provision_only:
        print(
            "Disabled infrastructure provisioned. Complete approved Graph/mailbox/workspace permissions before enabling."
        )
        return
    if not app["permissions_confirmed"]:
        raise ValueError(
            "App remains disabled. Approve Graph/mailbox/workspace permissions, set permissions_confirmed, then rerun with --update"
        )
    callback = api.call(
        "POST",
        "https://management.azure.com"
        + workflow_id
        + "/triggers/receive/listCallbackUrl?api-version=2016-06-01",
    )["value"]
    # The signed URL is a credential: keep it in memory and Key Vault, not generated JSON/logs.
    vault_url = f"https://{app['key_vault_name']}.vault.azure.net/secrets/{quote(app['callback_secret_name'], safe='')}?api-version=7.4"
    api.call(
        "PUT",
        vault_url,
        body={"value": callback, "contentType": "application/x.logicapp-callback"},
        resource="https://vault.azure.net",
    )
    from databricks.sdk import WorkspaceClient

    route = routes[str(settings["environments"][args.environment]["workspace_id"])]
    client = WorkspaceClient(host=route["host"])
    try:
        did = destination(
            client,
            settings["environments"][args.environment]["destination_name"],
            callback,
            update=args.update,
        )
    except Exception:
        raise RuntimeError(
            "Databricks notification destination setup failed; endpoint details suppressed. Check workspace admin access and destination configuration."
        ) from None
    output = ROOT / "generated/notification-destinations.json"
    output.parent.mkdir(exist_ok=True)
    ids = json.loads(output.read_text()) if output.exists() else {}
    ids[args.environment] = did
    output.write_text(json.dumps(ids, indent=2))
    print(
        f"Notification destination configured for {args.environment}; signed URL stored in Key Vault, not printed."
    )


if __name__ == "__main__":
    main()
