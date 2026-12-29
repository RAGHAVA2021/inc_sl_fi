# Logic App notifications to an Entra security group

Notifications start from Databricks' native job-success/job-failure webhooks. They do not depend on a final notebook starting successfully, so compute-startup failures can still be reported.

Both success and failure emails include environment, job name/ID, run ID/link, configured pipeline name, configured sources/layers, and every available task's stage, result, and pipeline ID. Start, finish, and notification-received times use Sydney local time through `AUS Eastern Standard Time` (the Windows identifier for Australia/Sydney), including daylight-saving changes. Missing run timestamps say `Unavailable`; notification-received time is not presented as the run completion time.

Failure emails additionally include task state messages, failed notebook error output (such as rejection reasons and health alerts), and available pipeline event messages/error details. Each error field is limited to 4,000 characters; full output remains behind the run link. Do not include secrets in notebook exceptions or pipeline logs because error text is emailed to the configured group.

Pipeline events are correlated using the failed task's pipeline ID and start/end window, bounded to the latest 100 ERROR events. Dataset names map to raw/bronze, silver, or gold and source identifiers. Combined gold lists its configured contributing sources; this does not identify one root-cause source. Startup/permission failures or events without a recognizable dataset remain unknown. Configured sources/layers describe job scope, not proof that those sources were processed. Task results show skipped tasks. No batch/row/file counts are inferred from a success event.

## Shared app or separate apps?

The recommended and supplied configuration uses **two Consumption Logic Apps**, `apps.dev` and `apps.prod`, generated from the same Python workflow definition. Give them separate managed identities, recipient groups, callback secret names, monitoring settings, and resource groups. They may use the same approved sender mailbox and existing Key Vault if policy permits; keep the callback secret names distinct. Dev changes then do not update the production workflow or grant the dev identity access to production diagnostics.

One Consumption Logic App is technically sufficient for both environments. To share it, define a complete `apps.shared` entry and set both environment bindings to `app: shared`. The identity then needs diagnostic access to both workspaces and both environments use the same sender and recipient security group. Dev and prod deployments update the same Azure resource, so serialize shared-app deployments and treat definition/configuration changes as production changes. Each workspace still has its own destination ID. Workspace IDs select configured routes; other workspaces receive HTTP 403. The signed callback URL is the authentication credential; a workspace ID alone is not proof of caller identity.

## Deployment identity and promotion

Use the existing **deployment service principal through GitHub OIDC**. A separate deployment principal per GitHub environment is preferred for production isolation; the same principal works if it is intentionally authorized for both scopes. Keep Graph consent and mailbox administration as one-time administrator steps, outside normal CI. The deployed Logic App's managed identity reads diagnostics and sends mail; it does not use the deployment principal at runtime.

| Identity/scope | Required permissions |
|---|---|
| Deployment principal / existing notification resource group | Contributor, or a custom role allowing workflow read/write and callback retrieval plus action-group and metric-alert read/write |
| Deployment principal / missing resource group | Resource-group creation permission at subscription scope, or have infrastructure administrators create the group first |
| Deployment principal / existing Key Vault | Secret-write permission, for example Key Vault Secrets Officer under Azure RBAC or `Set` under access policies |
| Deployment principal / selected Databricks workspace | Workspace admin for notification destinations; ACL management on deployed jobs/pipelines |
| One-time identity administrator | Graph `AppRoleAssignment.ReadWrite.All` and `Application.Read.All`, workflow-update permission for the identity tag, and workspace administration |
| Each Logic App identity | The Graph roles and mailbox restrictions below, workspace access, and `CAN_VIEW` on its environment's jobs/pipelines |

Logic App Contributor by itself does not cover action-group creation or Key Vault secret-data writes. Register the required Azure resource providers and allow runner-to-Azure/Key-Vault and Logic-App-to-Graph/Databricks connectivity.

Complete the first-time setup below for **dev**, test a real success and failure, then repeat it with `--environment prod`. Use the same reviewed commit and workflow definition. The existing GitHub workflow selects the target environment, creates/reuses that environment's destination, renders both success/failure hooks, deploys the bundle, and grants diagnostic ACLs. Select `update_notifications: true` when promoting this changed workflow definition to existing infrastructure.

## Configuration

Edit **`config/notifications.yml`**. It is shared infrastructure configuration, not a third Databricks environment file.

| Setting | Information required |
|---|---|
| `enabled` | Set true when notifications are being configured; false preserves existing direct-email fallback |
| `apps.<key>.subscription_id` | Azure subscription containing the app |
| `resource_group` | Resource group; created if absent and the deploying principal has permission |
| `location` | Azure region, for example `australiaeast` |
| `logic_app_name` | Stable resource name, unique in that resource group |
| `sender_mailbox` | Real Exchange Online sender mailbox approved by administrators |
| `entra_security_group_name` | Exact display name of the intended Entra security group |
| `key_vault_name` | Existing Key Vault for storing the signed callback URL |
| `callback_secret_name` | Secret name; never paste the callback URL into configuration |
| `monitoring_emails` | Independent SMTP addresses for notification-delivery failures |
| `permissions_confirmed` | Keep false until Graph consent, mailbox controls, and workspace identity setup are approved |
| `max_recipients` | Safety cap from 1 to 500; tenant/mailbox limits may require a lower value |
| `environments.<env>.app` | Shared or dedicated application entry |
| `workspace_id` | Actual numeric Databricks workspace ID, not an Azure ARM resource ID |
| `destination_name` | Stable, workspace-unique Databricks webhook destination display name |

`config/dev.yml` and `config/prod.yml` still supply actual workspace hosts and catalog/schema/source names for the stage map. Supply these values for every environment bound to the selected app, even when deploying it initially from dev.

## Security groups and email

A regular Entra security group has no mailbox. The workflow resolves the exact group display name, requires a unique security-group match, then enumerates its **transitive user members**, including users in nested groups. Devices, service principals, and nested-group objects themselves are not recipients.

The workflow reads each user's `mail` property and sends one message with those users in BCC, plus the sender mailbox in To. It does not assume a user principal name is a deliverable SMTP address. Mail-enabled security groups are also supported by enumerating their users; membership stays controlled in Entra.

Membership is paginated. Empty groups, duplicate group names, missing/inaccessible user mail values, an incomplete pagination loop, or a group over the configured recipient cap fail the workflow instead of silently notifying only some users. Hidden/special groups can require additional approved permissions; these are not automatically granted. External guests with mail values are included if they are members, so review the membership policy.

## Identities and prerequisites

The **deployment service principal** uses the existing GitHub-to-Azure OIDC login. It needs Azure resource-group/workflow/action-group/metric-alert creation or update permissions and permission to list the Logic App callback URL. It also needs Key Vault secret-write access, workspace notification-destination administration, and permission to grant read access on its deployed jobs/pipelines.

The **Logic App system-assigned managed identity** sends email and reads job diagnostics. It needs these administrator-approved Microsoft Graph application roles:

- `GroupMember.Read.All`: group resolution and transitive membership.
- `User.ReadBasic.All`: basic user properties including email addresses.
- `Mail.Send`: send from the configured mailbox.

Azure Contributor/Owner does not itself grant Graph application permissions. Scope/approve mailbox access using your organization's Exchange Online application-access controls; assigning `Mail.Send` alone can permit broader mailbox access than intended. Exchange policy creation is not performed automatically by these scripts.

The app identity must also be provisioned as a service principal in each bound Databricks workspace with workspace access. It receives only `CAN_VIEW` on the deployed jobs and pipelines for diagnostic API calls. It does not run data pipelines or receive UC data-read permissions from this feature. Private-workspace control-plane/API connectivity and organizational IP restrictions must allow the Logic App to make those calls; otherwise the message uses unknown-layer diagnostics and retains the run link.

## First-time setup

Complete configuration, set `enabled: true`, and keep `permissions_confirmed: false`. Use the intended authorized Azure CLI login; the scripts do not perform an interactive login or store client secrets.

1. Preview the workflow resource locally:

   ```bash
   python scripts/deploy_notifications.py --environment dev --plan
   ```

   This writes `generated/logic-app.dev.json` and makes no Azure calls.

2. Provision the disabled app identity and its Azure Monitor delivery-failure alert:

   ```bash
   python scripts/deploy_notifications.py --environment dev --provision-only
   ```

   The script creates the resource group/app/monitor resources if missing, reuses matching owned resources, and prints the nonsecret identity object ID. It refuses to overwrite unrelated resources.

3. An authorized administrator approves and provisions the identity. An optional idempotent helper is provided:

   ```bash
   python scripts/grant_notification_permissions.py --environment dev
   ```

   This is **not an ordinary CI step**. The caller needs Graph `AppRoleAssignment.ReadWrite.All` and `Application.Read.All` or equivalent approved administrative authority, plus Databricks workspace administration in the bound workspaces. The helper grants only the three roles above, provisions the workspace service principal, and records the nonsecret application ID on the owned Azure resource. Directory propagation can require retrying this setup later. Administrators may review/use equivalent manual procedures; retain the `identity-app-id` resource tag for subsequent ACL setup.

4. Have Exchange administrators approve/restrict the sender mailbox and verify the group resolves correctly. Set `permissions_confirmed: true`. This is an explicit operator confirmation, not proof automatically established by the script.

5. Enable the workflow and create/reuse the current workspace's destination:

   ```bash
   python scripts/deploy_notifications.py --environment dev --update
   ```

   `--update` is required for reviewed changes such as moving from disabled to enabled. It updates only resources tagged as owned by this project. The signed callback URL is stored in Key Vault and sent directly to the protected Databricks destination API; it is not printed or written to generated runtime JSON.

6. Render, validate, and deploy the bundle through the existing authorized workflow. Then grant the app read-only diagnostic access:

   ```bash
   python scripts/configure_notification_access.py --environment dev
   ```

   The GitHub workflow performs this after bundle deployment and before dev acceptance runs. With the supplied separate-app configuration, repeat **all first-time steps** for prod, including its own identity consent and mailbox restrictions. With a shared app, repeat destination/ACL setup for prod and reuse the already approved identity.

## Ordinary GitHub Enterprise deployments

The existing deployment workflow now ensures notification infrastructure/destination before rendering the bundle. Azure login is performed whenever notification infrastructure is enabled, including when Databricks itself uses direct GitHub federation. Both federations must be configured if that authentication combination is selected.

Generated jobs reference the workspace destination ID for **both success and failure**. This includes source groups, the view job, and the health job. Existing direct failure-email settings remain as a fallback. Only native job events are configured, avoiding one email for every task retry.

Matching notification infrastructure is reused. For a reviewed configuration/definition change, select the workflow's `update_notifications` input. The deployed app identity and callback destination are reused; deleting/recreating the app is not a rotation strategy. Use controlled `--update` to refresh a destination after callback-key rotation. Treat a destination name as project-owned; existing generic webhook URLs can be redacted by the Databricks API, so verify reused destinations during acceptance.

## Monitoring, delivery semantics, and testing

The HTTP trigger acknowledges accepted events with 202, then processes Graph lookup/email asynchronously. Azure Monitor watches the Logic App `RunsFailed` metric and alerts the independent SMTP addresses, including when Graph/group/mailbox permissions are broken. If diagnostic inspection fails, the app still attempts a basic email and then marks the notification workflow failed for monitoring. That diagnostic status does not change the job's success/failure outcome. A 202 from Graph means the mail request was accepted, not that Exchange guaranteed delivery; verify Exchange delivery policy and non-delivery reporting.

Webhook/action retries can produce duplicate messages. Delivery is not exactly once. A successful readiness-only job can be reported as a successful job even when no new data was published; inspect the run/task details rather than interpreting every job-success message as a new data load.

Before production use, verify:

1. A successful real source-group run emails the intended dev group members.
2. Raw/bronze, silver, and gold test failures show the appropriate dataset/layer when pipeline ERROR events expose it.
3. Startup/preflight failures show their actual task stage; missing diagnostics say unknown rather than attributing them to gold.
4. Shared-app dev/prod workspace routing and environment labels are correct; an unconfigured workspace is rejected.
5. Nested memberships, duplicate group names, guests, users without mail, group limits, and pagination behave as documented.
6. Breaking Graph consent/mailbox access causes an Azure Monitor delivery-failure alert; callback URLs never appear in CI logs/config files.
7. The app identity can read only the intended job/pipeline diagnostics. Restrict access to Logic App run history because recipient identities and operational metadata can be visible to authorized workflow readers.
8. Sydney run times are correct in both summer (AEDT) and winter (AEST); failed notebook output and pipeline error text reach the intended group. Success messages show actual task results, including readiness-only skips.

Local tests and Microsoft workflow-schema validation do not replace actual ARM deployment, Entra consent, workspace authentication, and email-delivery acceptance. No notification emails are sent by generation or local unit tests.

## Official references

- [Databricks job notification webhooks](https://learn.microsoft.com/en-us/azure/databricks/jobs/notifications)
- [Logic Apps managed-identity authentication](https://learn.microsoft.com/en-us/azure/logic-apps/authenticate-with-managed-identity)
- [Microsoft Graph transitive group membership](https://learn.microsoft.com/en-us/graph/api/group-list-transitivemembers)
- [Microsoft Graph sendMail](https://learn.microsoft.com/en-us/graph/api/user-sendmail)
- [Azure Databricks managed identities](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/azure-mi-auth)
