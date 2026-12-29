"""ONE-TIME ADMIN step: grant approved Graph app roles and provision the app in workspaces.

Requires an explicitly authorized Azure CLI administrator/service principal with Graph
AppRoleAssignment.ReadWrite.All and Application.Read.All, plus Databricks workspace admin.
Does not configure Exchange mailbox scoping: that remains an Exchange administrator step.
"""

import argparse
from urllib.parse import quote

from deploy_notifications import AzureAPI, load_settings

GRAPH = "https://graph.microsoft.com/v1.0"
ROLES = {"Mail.Send", "GroupMember.Read.All", "User.ReadBasic.All"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", required=True, choices=["dev", "prod"])
    args = parser.parse_args()
    settings, app, routes, _ = load_settings(args.environment, provisioning=True)
    if app is None:
        raise SystemExit("Enable notification configuration first")
    api = AzureAPI(app["subscription_id"])
    workflow_url = (
        "https://management.azure.com/subscriptions/"
        + quote(app["subscription_id"], safe="")
        + "/resourceGroups/"
        + quote(app["resource_group"], safe="")
        + "/providers/Microsoft.Logic/workflows/"
        + quote(app["logic_app_name"], safe="")
        + "?api-version=2019-05-01"
    )
    workflow = api.call("GET", workflow_url)
    object_id = workflow["identity"]["principalId"]

    def graph(method, path, body=None):
        return api.call(method, GRAPH + path, body=body, resource="https://graph.microsoft.com")

    principal = graph("GET", f"/servicePrincipals/{object_id}?$select=id,appId")
    resource = graph(
        "GET",
        "/servicePrincipals?$filter="
        + quote("appId eq '00000003-0000-0000-c000-000000000000'", safe="")
        + "&$select=id,appRoles",
    )["value"]
    if len(resource) != 1:
        raise ValueError("Microsoft Graph service principal lookup was not unique")
    resource = resource[0]
    current = []
    page = graph("GET", f"/servicePrincipals/{object_id}/appRoleAssignments")
    while True:
        current.extend(page["value"])
        link = page.get("@odata.nextLink")
        if not link:
            break
        if not link.startswith(GRAPH + "/"):
            raise ValueError("Unexpected Graph pagination host")
        page = api.call("GET", link, resource="https://graph.microsoft.com")
    for name in sorted(ROLES):
        role = next(
            role
            for role in resource["appRoles"]
            if role["value"] == name and "Application" in role["allowedMemberTypes"]
        )
        if not any(
            row["appRoleId"] == role["id"] and row["resourceId"] == resource["id"]
            for row in current
        ):
            graph(
                "POST",
                f"/servicePrincipals/{object_id}/appRoleAssignments",
                {"principalId": object_id, "resourceId": resource["id"], "appRoleId": role["id"]},
            )
        print(f"Approved Graph role ensured: {name}")
    # The application ID is nonsecret; retain it on the owned ARM resource for later ACL deployment.
    api.call(
        "PATCH",
        workflow_url,
        body={"tags": {**workflow["tags"], "identity-app-id": principal["appId"]}},
    )
    from databricks.sdk import WorkspaceClient

    for route in routes.values():
        client = WorkspaceClient(host=route["host"])
        matches = list(
            client.service_principals.list(filter=f'applicationId eq "{principal["appId"]}"')
        )
        if len(matches) > 1:
            raise ValueError("Managed identity has ambiguous workspace service principal records")
        if not matches:
            client.service_principals.create(
                application_id=principal["appId"], display_name=app["logic_app_name"]
            )
        print(f"Workspace identity ensured for {route['environment']}")
    print(
        "Have Exchange administrators restrict/approve the sender mailbox, then set permissions_confirmed and enable the app with --update."
    )


if __name__ == "__main__":
    main()
