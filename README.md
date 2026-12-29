# Serverless Azure Databricks file ingestion

For folder purposes, edit locations, and source onboarding steps, see [the developer guide](docs/developer-guide.md).

For Logic App success/failure email notifications to an Entra security group, see [notification setup](docs/notifications.md). Configure subscription, resource group, sender, security-group name, and shared/separate app routing in `config/notifications.yml`.

To audit the deployment service principal's existing Azure, Databricks and Unity Catalog permissions, edit the top variables in `scripts/check_permissions.py` and run it manually for dev/prod during initial setup or after permission changes. This standalone checker is not invoked by the deployment workflow or bootstrap scripts. It supports separate Logic App/workspace subscriptions and reports assigned, missing and unknown permissions without cloud changes. See [permission checker instructions](docs/permissions.md#run-the-read-only-permission-checker).

This project processes **Parquet files already available in Azure Storage**. It contains no source-system extraction, source connectors, or workflow that uploads extracted data to Azure. Internal admitted-file copies remain within Azure Storage and isolate complete groups for Auto Loader.

The implementation uses **Auto Loader, Declarative Automation Bundles (DABs), Lakeflow Jobs, and Lakeflow Spark Declarative Pipelines**, deployed from GitHub Enterprise through your Azure service principal and existing OIDC federation. Actual workspace execution and business results still require validation in your environments.

## Processing layout

| Group | Sources | Silver | Gold |
|---|---|---|---|
| s1 | S1 | AUTO CDC, current state | — |
| s2 | S2 | AUTO CDC, current state | — |
| s3 | S3 | Append-only | — |
| combined | S4, S5 | Separate AUTO CDC tables | Joined materialized view |
| s6 | S6 | Newest complete nonempty snapshot | — |

Each group owns one serverless job and one serverless declarative pipeline. `sources: [s4, s5]` and `gold_enabled: true` define a combined group. Extend the list and the configured join definitions to support four or more sources. A source cannot belong to two groups. Moving an already deployed table between pipelines requires a separately reviewed ownership/checkpoint migration.

```mermaid
flowchart LR
    A[Existing ADLS files] --> B[File-arrival job trigger]
    B --> C[Auto Loader metadata inventory]
    C --> D[Match complete group batches]
    D -->|Missing member| E[Record WAITING and exit]
    D -->|All members ready| F[Shared transformation preflight]
    F -->|Bad delivery| R[Persist REJECTED and alert]
    F -->|Valid| G[Stage admitted immutable files]
    G --> H[Auto Loader bronze in declarative pipeline]
    H --> I[Source silver tables]
    I --> J[Optional gold materialized view]
    J --> K[Completion ledger and result assertions]
```

The job exits when a group is incomplete; it does not keep compute polling. Arrivals from any member trigger reevaluation. Trigger paths must cover all member sources under a common monitored parent. There are no fixed-time ingestion schedules. An hourly health job monitors failures and freshness.

## Delivery modes: existing filenames or existing manifests

The default `delivery_mode: filename` supports your current timestamp-suffixed Parquet files **without requiring manifests**. Supply each source's actual filename regex, capture-group index, and timestamp format in `config/sources.yml`.

Example only:

```yaml
filename_regex: '^source_(\d{8}_\d{6}[+-]\d{4})\.parquet$'
batch_id_group: 1
batch_timestamp_format: '%Y%m%d_%H%M%S%z'
```

This mode requires **exactly one completed immutable Parquet file per source per logical batch**. Captured batch identifiers must match exactly across group members. If S4 and S5 filename times differ, supply an agreed common batch mapping before use; the code cannot infer which unmatched files belong together.

Sydney times without offsets are accepted when unambiguous. Ambiguous/nonexistent times at daylight-saving transitions are rejected; use an explicit offset or an agreed unambiguous identifier. Batch order is converted to UTC microseconds. Source CDC ordering still comes from record-level source keys/sequences, not filenames or ingestion time.

For multi-file snapshots/extracts, use `delivery_mode: manifest` with an **existing** completion contract adapted to `Delivery.parse`. Manifests are expected directly under `<source_path>/_manifests/*.json`; see `examples/manifest.json`. A manifest provides a shared batch ID/version and the full immutable file list with byte sizes. Do not fabricate completeness or assume a quiet directory proves that every part is present. This project does not change or implement upstream extraction.

Set `delivery.contract_confirmed: true` only after confirming the real file-publishing and batch-matching contracts. File-age/debounce checks are additional checks, not a proof of multi-file completion. Confirm file immutability; size checks cannot detect an in-place edit to the same byte length.

## Inventory, admission, and recovery

A checkpointed Auto Loader stream inventories metadata into separate control Delta tables. Binary-file content is excluded from the metadata projection. Completed/rejected batches are excluded by distributed Delta joins, and pending driver-side metadata is bounded by `max_pending_files`. Retain the inventory tables and their checkpoints together. Initial existing files are discovered by an explicit first group run.

The processing pipeline reads a stable admitted staging path. It never filters incomplete raw landing files out of a stream after checkpoint consumption. Complete group batches are preflighted, marked STAGED, and copied to deterministic paths; interrupted copies are repaired before a pipeline task can start. This requires additional Azure storage/copy budget. Never run the pipeline independently while its job is staging.

Preflight and pipeline execution dispatch through the **same** source `apply()` function. Metadata preservation is checked during preflight. S6 also has a publication-time nonempty guard after the custom transformation, retaining the prior publication if the transformed snapshot is empty.

The ledger includes WAITING, STAGED, SUCCEEDED, REJECTED, REVIEW_REQUIRED, and operationally acknowledged SKIPPED states:

- Invalid data before admission is persisted as REJECTED. Unrelated complete batches can continue; a separate job task fails to notify operators about outstanding rejections.
- Credential, connectivity, and unexpected code errors become REVIEW_REQUIRED and fail the job; they are never silently classified as bad data.
- An interrupted STAGED batch cannot be automatically skipped or rejected because some files might already be visible to Auto Loader. Recovery must repair it before another pipeline update.
- Correct rejected deliveries using new immutable batch identifiers. An operator must review and acknowledge the original rejection; no rejection is automatically labeled successful.

See `docs/operations.md` for controlled acknowledgment and acceptance steps.

## Configuration and files

- `config/dev.yml`, `config/prod.yml`: the only environment configuration files; workspace host, service principal IDs, Azure/UC settings, paths, resource names, groups, trigger states, and monitoring.
- `config/sources.yml`: shared schemas, file patterns, source keys/sequences, transformations, quality rules, and freshness SLAs.
- `scripts/render_bundle.py`: validates the selected environment and renders supported bundle resources plus runtime JSON.
- `databricks.yml`: includes generated resource definitions.
- `src/ingestion/sources/`: source-specific transformation modules.
- `src/pipelines/group_pipeline.py`: the shared declarative pipeline definitions.
- `src/notebooks/`: readiness, completion, output validation, rejection alert, health, and view tasks.
- `sql/views/`: versioned ordinary-view SQL.
- `.github/workflows/`: Enterprise-compatible checks and service-principal deployment.

`generated/resources.yml` and `generated/runtime.json` are derived and ignored by Git. Render one target per checkout. Do not edit generated files or use the same deployment root for dev and prod. The root must be under `/Workspace/Users/<deployment_client_id>/`, because every workspace user can edit `/Workspace/Shared`. Landing/staging prefixes and UC objects are distinct by environment, including for shared-metastore workspaces.

## Local checks

Use Python 3.11+ and the unified Databricks CLI. Bundle definitions are checked against CLI 1.19.0.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev,fixtures]'
ruff check .
ruff format --check .
pytest -q
python scripts/render_bundle.py --environment dev --template
python scripts/validate_bundle_schema.py
```

`--template` performs structural review only. Normal rendering rejects placeholders, unconfirmed delivery contracts, missing notifications/SQL assertions, unreviewed transforms, disabled health monitoring, and missing freshness SLAs. Local tests and JSON schema checks do not execute Databricks runtime APIs or prove business correctness.

Fixtures under `examples/fixtures/` are clearly illustrative, not your actual schemas. `scripts/create_fixtures.py` writes synthetic files locally only; it never uploads them or extracts source data.

## GitHub Enterprise CI/CD through a service principal

`checks.yml` runs on pull requests. `deploy.yml` is dispatched against the reviewed commit and a GitHub Environment named `dev` or `prod`. Configure required reviewers, protected deployment branches, and an approved runner label using `DATABRICKS_RUNNER` (self-hosted where private networking or Enterprise Server requires it).

The deployment identities come from the selected environment config. The default `auth.mode: azure-cli` uses `azure/login` to authenticate your **Azure service principal with existing GitHub-to-Azure OIDC**, then uses Databricks Azure CLI authentication. It does not use an interactive developer identity, a PAT, or a client secret. If direct GitHub-to-Databricks federation is already configured, select `github-oidc` instead.

`deployment_client_id` is the principal used by GitHub Actions; `runtime_client_id` is the principal used to run jobs/pipelines. They must be different service principals, and each environment needs its own runtime principal; strict validation enforces both. Dev and prod may share a deployment principal, which prints a warning because a dev deployment then runs with an identity that can change prod. A separate prod deployment principal only needs its ID in `config/prod.yml` and its own OIDC federated credential. The Access Connector managed identity provides storage access and remains a separate Azure identity.

The workflow:

1. Runs lint/tests and strict config validation.
2. Authenticates through OIDC as the configured deployment principal.
3. Validates the bundle, bootstraps/verifies Unity Catalog, then deploys with DABs.
4. For dev, **must execute every configured group with complete existing dev input batches and configured SQL result assertions**. A skipped/no-data job does not count as acceptance.
5. Writes a revision-bound validated-dev artifact only after those checks pass.
6. For production, requires that successful dev artifact for the same commit, including evidence of actual processing and passing assertions. Older deployment-only artifacts are not accepted.

All external action refs are pinned to commits read from the official repositories. Enterprise policies must permit or mirror those commits. Artifact steps handle Enterprise Cloud (including enterprise domains) and Enterprise Server separately. Set the GitHub Environment variable `GITHUB_ENTERPRISE_SERVER=true` only for Enterprise Server; leave it unset for Enterprise Cloud. Production approval remains in GitHub Environments. Supplying complete dev test batches is a release prerequisite; the workflow does not generate/extract/upload upstream data.

## Bootstrap and first run

Complete the inputs in `docs/required-inputs.md`. Configure the existing Access Connector, RBAC, workspace service principal, OIDC trust, managed storage, serverless networking, and SQL warehouse first.

For existing external locations, enable managed file events through your approved Azure provisioning process. The bootstrap verifies required landing-location file events and does not silently enable them without configuration. `enable_file_events_on_create` is an explicit opt-in for creating new locations when the required Azure event/queue permissions have already been provisioned.

The catalog must already exist. Bootstrap verifies catalog access before changing resources, then creates or verifies credentials, locations, schemas, admitted volume, batch ledger, and grants. Existing identity/URL conflicts fail. The deployment principal receives landing read access needed to configure file-arrival triggers; the runtime principal receives the required UC access. See `docs/permissions.md`.

For explicitly authorized local deployment with a user-selected profile:

```bash
export DATABRICKS_CONFIG_PROFILE='<your-selected-profile>'
python scripts/render_bundle.py --environment dev
python scripts/bootstrap.py --environment dev
# Actual workspace validation/deployment is separate from local tests:
databricks bundle validate --strict --target dev
databricks bundle deploy --target dev
```

Ingestion triggers start PAUSED in each environment config. Set each trigger to UNPAUSED after initial verification. The health job is explicitly UNPAUSED; per-resource pause values are retained in rendered configuration. Verify resolved pause states in your workspace. Choose STANDARD serverless performance for this workload without a stated tight latency SLA.

The `deploy_views` job is separately rerunnable once referenced tables exist. Ordinary views read current table contents; they do not require scheduled refresh after each ingestion.

## Remaining production prerequisites

Real schemas, transformations, primary keys/change sequence/delete semantics, filename patterns, group batch mapping, gold joins, freshness thresholds, expected output assertions, Azure identities/permissions/networking, and Enterprise OIDC settings are still required. Incremental sources default to SCD Type 1; partial-update/null semantics and CDC tombstone retention must match the source contract.

Auto Loader tracks physical files; append business-event deduplication is not enabled without a confirmed event contract. Gold is current-state gold after complete matched batches, not historical as-of gold. Materialized-view updates are atomic per table; there is no multi-table transaction across silver and gold. Pipeline failure may leave some silver tables advanced; stable checkpoints and source sequences support convergence on retry. Code rollback cannot undo already applied data.

No cloud resources were deployed and no billed processing was executed while making these fixes. Production approval still requires the documented workspace integration, business-output, and recovery tests.
