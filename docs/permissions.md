# Identities and prerequisites

## Run the read-only permission checker

**This is a standalone manual audit for initial setup, not a deployment step.** Neither the GitHub deployment workflow nor the deployment/bootstrap scripts invoke `scripts/check_permissions.py`. Run it manually for dev and prod before the initial deployment to review existing access. You can rerun it after permission changes or when troubleshooting access failures; it is not limited to a single execution. Its reports do not grant permissions or gate subsequent deployments automatically.

Use [`scripts/check_permissions.py`](../scripts/check_permissions.py). Set the editable variables at the top for the environment being audited. Empty overrides use the existing environment/notification YAML; schema names, staging-volume name and expected job/pipeline names come from that environment's YAML. You can fill just the script's overrides without completing unrelated ingestion contract placeholders.

Set these values in particular:

- `DEPLOYMENT_CLIENT_ID`, `EXPECTED_TENANT_ID`, `RUNTIME_CLIENT_ID`.
- `LOGIC_APP_SUBSCRIPTION_ID`, `LOGIC_APP_RESOURCE_GROUP`, `LOGIC_APP_NAME`.
- `KEY_VAULT_SUBSCRIPTION_ID` (defaults to the Logic App subscription), `KEY_VAULT_RESOURCE_GROUP`, `KEY_VAULT_NAME`, `CALLBACK_SECRET_NAME`.
- `DATABRICKS_SUBSCRIPTION_ID`, `DATABRICKS_RESOURCE_GROUP`, `DATABRICKS_WORKSPACE_NAME` (the Azure resource name), `DATABRICKS_HOST`.
- `BUNDLE_ROOT`, `SQL_WAREHOUSE_ID`, `CATALOG_NAME`, `STORAGE_CREDENTIAL_NAME`, and the two external-location names if their YAML values are not already correct.

The Logic App, Key Vault and workspace may be in different subscriptions accessible through the same tenant/login. Every Azure API request uses the target resource's subscription in its URL. The script does not switch your active Azure CLI subscription. Shared Logic Apps are supported: use the same Logic App/vault settings when auditing dev and prod, and change the workspace/UC settings to the selected environment.

Authenticate Azure CLI **as the deployment service principal being checked**, using the existing authorized OIDC/certificate/service-principal login process. A personal/admin login is rejected even if it could inspect the target application's roles; otherwise caller-effective permission checks would report the wrong identity. Install the project dependencies in your Python environment, then run from the project:

```bash
python scripts/check_permissions.py --environment dev
python scripts/check_permissions.py --environment prod
```

Update the overrides when switching environments, or leave environment-specific overrides empty and maintain their values in the appropriate YAML. `--environment` selects the YAML; it does not replace explicitly edited overrides at the top. `CHECK_NOTIFICATIONS=True` checks notification prerequisites even before notifications are enabled. Set it false only when auditing a deployment that will omit notifications. Nonempty `JOB_IDS`/`PIPELINE_IDS` override discovery by configured names; include every project resource ID to check.

Results appear in the terminal and in `generated/permissions-audit.<env>.txt` and `.json`:

| Status | Meaning |
|---|---|
| `ASSIGNED` | Required action/privilege is advertised by readable permission metadata, a matching ACL, or the applicable ownership/administrative authority |
| `MISSING` | A required grant is absent from complete/readable metadata, or a verified prerequisite such as managed file events is disabled |
| `UNKNOWN` | The API failed/was forbidden, membership/metadata was incomplete, a resource was absent or invisible, or a creation-only requirement could not be established conclusively |
| `EXCESSIVE` | The runtime principal holds an administrative right it must not have, or both roles use the same application |
| `INFO` | Scope notes, direct Azure role names/scopes, or checks belonging to other identities |

Exit status is `1` if anything is missing or excessive, `2` if nothing is known missing but there are unknowns/setup errors, and `0` if checked requirements are satisfied. Reports contain resource/role identifiers and permission evidence, but no access tokens, callback URLs or secret values.

The checker uses GET APIs and Azure CLI token acquisition only. It never submits SQL, starts jobs, sends email, retrieves secret values, grants access, or creates test resources. It checks Azure caller permissions (including inherited grants and custom-role action exclusions), vault RBAC/access policies, workspace identity/groups/entitlements, Run as eligibility, folder/warehouse/job/pipeline ACLs, and UC effective grants/ownership. Catalog creation is excluded. Before resources exist, their metadata can be unavailable; inherited grants are checked where possible and unresolved creation prerequisites stay conditional.

This audits the **deployment principal**, and reads the **runtime principal's** Databricks access through the deployment login: rights it needs, plus rights it must not have (workspace admin, edit/manage access to deployed code, jobs or pipelines, and ownership or `MANAGE` on configured Unity Catalog objects). The runtime principal's Azure roles are not checked; it needs none. The storage managed identity, Logic App identity, and one-time Graph administrator require their own checks. Azure Policy/deny assignments, PIM activation, network rules, serverless availability, mailbox scoping and actual GitHub federation execution can still prevent an operation despite advertised grants. No live write capability is claimed from a read-only audit.

## Project permission audit

This matrix follows the current GitHub deployment workflow, UC bootstrap, serverless jobs/pipelines, dev acceptance runner, and notification scripts. It describes required access; it does not prove that a tenant/workspace has granted it. Configuration still contains placeholder application/resource IDs. Apply each environment's grants only to that environment. `deployment_client_id` and `runtime_client_id` must identify different applications.

Setup in order: use the existing OIDC-linked service principal for deployment; create one runtime service principal per environment and assign it to that workspace (no Azure roles, OIDC or client secret needed); give the deployment principal **Service Principal User** on each runtime principal it deploys; add a federated credential for each GitHub environment. Then fill in the config and run the permission checker.

```mermaid
flowchart LR
    GH[GitHub Actions] -->|OIDC, no stored secret| D[Deployment principal]
    D -->|deploys code, jobs, pipelines; UC bootstrap| W[Databricks workspace]
    D -.->|sets run_as| R[Runtime principal per environment]
    T[File arrival / health schedule] --> J[Jobs and pipelines] -->|run as| R
    R -->|UC grants| UC[Tables and volumes]
    UC -->|storage credential| M[Access Connector identity] --> S[Azure storage]
```

The deployment principal owns the schemas and external locations it creates, so it can reach business data by granting itself access. Use a separate provisioning identity if your policy forbids that.

Four identities have different responsibilities:

| Identity | Configuration / purpose |
|---|---|
| Deployment service principal | `auth.deployment_client_id`; GitHub OIDC, bundle deployment, UC bootstrap, acceptance runs, notification infrastructure/destination setup |
| Runtime service principal | `auth.runtime_client_id`; job/pipeline Run as identity, transformations, inventory, batch ledger, views, validation, health |
| Storage managed identity | `azure.access_connector_id` and optional `managed_identity_id`; Azure storage authorization behind the UC credential |
| Logic App managed identity | Created for each configured notification app; reads Databricks diagnostics and sends email |

## Deployment service principal: Azure and identity federation

| Scope | Required access / reason |
|---|---|
| Entra application / GitHub environment | A federated identity credential matching the GitHub issuer, audience and environment subject; GitHub workflow `id-token: write` enables token issuance but is not Azure RBAC |
| Notification resource group | Contributor, or equivalent custom permissions for resource-group read, workflow read/write, `Microsoft.Logic/workflows/triggers/listCallbackUrl/action`, action-group read/write and metric-alert read/write |
| Subscription, only if creating a resource group | `Microsoft.Resources/subscriptions/resourceGroups/write` at a scope covering the new group; avoid subscription-wide Contributor by creating the group administratively first |
| Existing callback Key Vault | Secret `Set` access under a vault access policy, or an RBAC role permitting secret writes such as Key Vault Secrets Officer; Contributor on the vault/RG does not provide RBAC secret-data access |
| Existing Databricks workspace Azure resource | Azure Contributor is not required simply to call Databricks APIs as a principal already assigned to that workspace; workspace authorization below is separate |

Notification Azure permissions are used only when notifications are enabled. The scripts do not create storage accounts, Access Connectors, workspaces or Key Vaults, and do not assign Azure roles. Owner/User Access Administrator is therefore not an ordinary CI requirement. Provision providers, existing storage identities, storage RBAC and networking administratively. The runner must reach Azure ARM, Key Vault and the workspace APIs.

## Deployment service principal: Databricks workspace

| Object / operation | Required access |
|---|---|
| Workspace assignment | Active service principal assigned to the workspace with workspace access; configure Databricks federation as well if `auth.mode: github-oidc` |
| Notification destination administration | Workspace admin is required by the current destination API; Azure Contributor alone does not grant this |
| Runtime identity | Service Principal User role on the configured runtime principal for setting Run as; account restrictions may require explicit assignment even for workspace admins |
| Bundle root and synced files | The root is in the deployment principal's own folder, `/Workspace/Users/<deployment_client_id>/file_ingestion/<env>`. The bundle grants the runtime principal `CAN_RUN` on it: enough to read and run code, not to change it. Operators no longer see deployed source by default |
| Jobs and pipelines | Create resources; owner/CAN_MANAGE-equivalent management of existing project resources and their ACLs; permission to configure the runtime identity |
| Bootstrap SQL warehouse | Databricks SQL access entitlement where required and `CAN_USE` on `operations.bootstrap_warehouse_id`; permission to submit/read/cancel its own SQL statements |
| Dev acceptance | Permission to start project jobs and inspect their runs/task output; job ownership/CAN_MANAGE already covers this |
| File-arrival triggers | `READ FILES` on the landing external locations and permission to manage the jobs; bootstrap grants location read access to the deployment principal |

Workspace admin is needed by the current enabled-notification deployment path. If administrators manage notification destinations separately, ordinary bundle deployment can use narrower workspace/resource permissions. Workspace administration does not replace UC ownership/grant authority on existing objects.

## Deployment service principal: Unity Catalog bootstrap

The workflow currently runs `scripts/bootstrap.py` **on every deployment**, not only on first setup. Its provisioning/grant permissions must remain available unless that workflow step is explicitly moved to a separate provisioning process.

| UC object / scope | Required privilege or authority |
|---|---|
| Metastore | `CREATE STORAGE CREDENTIAL` and `CREATE EXTERNAL LOCATION` when creating those objects; catalogs must already exist and `CREATE CATALOG` is not required |
| Storage credential | `CREATE EXTERNAL LOCATION` on the credential as well as on the metastore; credential validation requires credential ownership, metastore administration, or that pair of privileges |
| Catalog | `USE CATALOG`, `CREATE SCHEMA` for missing schemas, and authority to grant catalog access |
| Bronze/silver/gold/control/reporting schemas | `USE SCHEMA`; creation/grant authority appropriate to each existing schema; `CREATE TABLE` on the control schema for the batch ledger |
| Staging external location | `CREATE EXTERNAL VOLUME` when creating the external staging volume |
| Control schema | `CREATE VOLUME` when creating the staging volume, plus catalog/schema usage |
| Existing catalog managed storage | Provisioned by administrators; bootstrap only checks `managed_storage_root` if configured and does not create or modify catalog storage |
| Locations, catalog, schemas, volume, batch ledger | Ownership or applicable `MANAGE`/parent-owner authority sufficient to execute all bootstrap grants to runtime and reader principals; creation privileges alone do not let CI grant on unrelated existing objects |

Creating an object usually makes the creator its owner. Existing objects require explicit access and grant authority. `MANAGE` is not a substitute for data/creation privileges needed to execute SQL. Credential validation still runs when storage objects already exist. No metastore-admin role is inherently required if the necessary privileges and ownership/grant authority are delegated correctly.

## Storage managed identity

An existing Azure Databricks Access Connector (system- or user-assigned identity) backs the UC storage credential. Assign least-privilege Azure blob data roles for landing read/list access and admitted-staging read/write/list access. Do not grant the deployment service principal broad storage access just to run pipelines. Exact Azure role scopes, firewall rules, trusted-service settings, and serverless network connectivity configuration/private endpoints must be verified for your organization.

Landing file events must be provisioned or explicitly enabled on creation using approved Azure event/queue permissions. Auto Loader maintains the metadata inventory and the bootstrap verifies required landing file-event support.

| Storage purpose | Azure permissions on the storage identity |
|---|---|
| Landing file read/list | Appropriate blob read authorization, commonly Storage Blob Data Reader at the landing container; support any required delegation/ADLS ACL configuration |
| Admitted staging read/write/list/delete | Storage Blob Data Contributor at the staging container, or equivalent scoped authorization |
| Managed table storage | Read/write authorization on the configured catalog/metastore managed storage through its backing storage identity; this can be a separate existing managed-storage identity |
| Managed file-event consumption | Storage Queue Data Contributor at the required queue/account scope |
| Automatic event/queue provisioning | Storage Account Contributor and EventGrid EventSubscription Contributor at the applicable storage/event source scope, in addition to queue access; administrators can instead preconfigure supported notification infrastructure |

Azure container RBAC does not isolate folder prefixes. When dev/prod share a container, use an explicitly reviewed ADLS ACL/ABAC design or separate containers/accounts rather than assuming path names provide an authorization boundary. Storage and event permissions belong to the storage identity, not automatically to the deployment or runtime principal.

## Bootstrap/deployment application

The GitHub OIDC identity must be a workspace service principal and have the necessary permissions to create/manage bundle jobs and pipelines, deploy workspace files, and run as the configured runtime principal. Configure Service Principal User/appropriate run-as entitlement for that principal. Give it access to the bundle root, serverless services, and the SQL warehouse used for bootstrap.

UC bootstrap requires CREATE STORAGE CREDENTIAL and CREATE EXTERNAL LOCATION on the metastore, appropriate privileges on the credential, and ownership/MANAGE or sufficient creation/grant privileges on existing objects. The catalog must already exist; CREATE CATALOG and CREATE MANAGED STORAGE are not required by this bootstrap. It still needs USE CATALOG, CREATE SCHEMA for missing schemas, and authority to grant catalog access. Creating an external staging volume needs CREATE VOLUME on its schema and CREATE EXTERNAL VOLUME on its external location. Review the deployment identity's ability to grant runtime access to existing schemas and tables.

These are administrative bootstrap powers. In a stricter organization, run bootstrap separately using a dedicated provisioning identity, and omit the bootstrap step from ordinary deployment after administrators have supplied matching objects/grants.

## Runtime application

Bootstrap grants the configured runtime principal USE CATALOG, USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW, SELECT/MODIFY on the configured schemas, READ FILES on landing/staging locations, and READ/WRITE VOLUME on staging. The batch ledger receives explicit SELECT/MODIFY grants. Validate these against organization policy and reduce broad schema-level grants if separate per-table ownership management is required.

The runtime principal also needs workspace/serverless entitlements. The bundle grants it `CAN_RUN` on the deployed folder and pipelines and `CAN_MANAGE_RUN` on jobs, so it can start runs but not edit definitions. Readers receive catalog/schema usage and SELECT on silver, gold, and reporting schemas. Operator groups manage job runs and view pipelines; they are not granted independent pipeline execution by this bundle.

The bootstrap checks the Access Connector/managed identity, credential name, location URL/read-only mode, and staging-volume URL for existing objects. It never silently changes conflicting storage identities or paths. Azure Access Connector creation, RBAC, workspace identity provisioning, metastore attachment, serverless enablement, federation, and network setup are prerequisites.

## Updated managed file events and Enterprise deployment

Landing external locations configured with `file_events_required: true` must have managed file events enabled. The bootstrap now verifies this instead of creating a location with file events disabled and relying on unbounded listing. Provision event/queue permissions through your Azure infrastructure process, or explicitly opt in to event setup on new locations after granting the required roles. The deployment principal is granted READ FILES as well as the runtime principal because trigger configuration requires read access.

GitHub Enterprise defaults to `azure-cli` auth after `azure/login` authenticates the configured deployment application through existing Azure OIDC. Direct `github-oidc` remains available when Databricks federation is configured. Both use the service principal, not a developer PAT. The runtime application ID must be different.

Inventory Delta tables are created by the runtime job in the control schema. The runtime principal needs CREATE TABLE and SELECT/MODIFY there, plus READ/WRITE VOLUME on the admitted volume for inventory checkpoints. Inventory metadata queries use table privileges and do not need direct Azure credentials in notebooks.

The runtime also receives `WRITE FILES` on non-read-only external locations in the actual bootstrap code. Current schema-level `SELECT`/`MODIFY` grants cover existing and future objects in those schemas and are broader than a per-table design. Replacing existing reporting views requires appropriate view ownership/manage authority in addition to the schema creation and source-read privileges. Confirm the runtime can read synced notebooks, Python modules, SQL templates and `generated/runtime.json`; these file permissions are not established by UC grants.

## Notification runtime identity and one-time administrator

Each Logic App identity needs Graph application roles `GroupMember.Read.All`, `User.ReadBasic.All` and `Mail.Send`, approved Exchange restrictions for its sender mailbox, Databricks workspace assignment/access, and `CAN_VIEW` on its environment's jobs/pipelines. It does not need UC SELECT or Azure storage roles to read diagnostic APIs. See [notification setup](notifications.md).

`scripts/grant_notification_permissions.py` is a separate one-time administrator operation. Its caller needs Graph `AppRoleAssignment.ReadWrite.All` and `Application.Read.All` (with any applicable Entra administrative role for delegated access), workflow update permission for the identity metadata tag, and workspace administration to provision the Logic App principal. These Graph powers are not needed for ordinary CI, and Azure Owner/Contributor does not confer them. Exchange mailbox restriction setup remains an administrator prerequisite.

## References

- [Azure managed identity storage and file-event roles](https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/azure-managed-identities)
- [Unity Catalog privileges reference](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/access-control/privileges-reference)
- [Storage credential validation permissions](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/reference/storage-credentials-commands)
- [Jobs management and Run as permissions](https://learn.microsoft.com/en-us/azure/databricks/jobs/privileges)
- [Notification destination administration](https://learn.microsoft.com/en-us/azure/databricks/admin/workspace-settings/notification-destinations)
- [Key Vault Azure RBAC roles](https://learn.microsoft.com/en-us/azure/key-vault/general/rbac-guide)
