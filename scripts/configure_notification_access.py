"""Grant the Logic App managed identity read-only access to deployed jobs and pipelines."""

import argparse
import json
import subprocess
from urllib.parse import quote

from deploy_notifications import AzureAPI, load_settings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", required=True, choices=["dev", "prod"])
    args = parser.parse_args()
    _, app, routes, _ = load_settings(args.environment)
    if app is None:
        return
    api = AzureAPI(app["subscription_id"])
    url = (
        "https://management.azure.com/subscriptions/"
        + quote(app["subscription_id"], safe="")
        + "/resourceGroups/"
        + quote(app["resource_group"], safe="")
        + "/providers/Microsoft.Logic/workflows/"
        + quote(app["logic_app_name"], safe="")
        + "?api-version=2019-05-01"
    )
    workflow = api.call("GET", url)
    application_id = workflow.get("tags", {}).get("identity-app-id")
    if not application_id:
        raise ValueError(
            "Run the one-time approved identity/Graph setup before enabling notification access"
        )
    summary = json.loads(
        subprocess.check_output(
            ["databricks", "bundle", "summary", "--target", args.environment, "--output", "json"],
            text=True,
        )
    )
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel

    route = next(route for route in routes.values() if route["environment"] == args.environment)
    client = WorkspaceClient(host=route["host"])
    for kind in ["jobs", "pipelines"]:
        for item in summary["resources"].get(kind, {}).values():
            client.permissions.update(
                kind,
                str(item["id"]),
                access_control_list=[
                    AccessControlRequest(
                        service_principal_name=application_id,
                        permission_level=PermissionLevel.CAN_VIEW,
                    )
                ],
            )
    print("Logic App read-only access configured for deployed job/pipeline diagnostics.")


if __name__ == "__main__":
    main()
