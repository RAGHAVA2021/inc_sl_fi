# Developer guide: folders, configuration, and source onboarding

This guide describes the current repository and where developers should make changes. The project starts with **Parquet files already in Azure Storage**. Source-system extraction is outside its scope.

## 1. Which locations should I edit?

| Location | Normal developer edits | Information to provide |
|---|---|---|
| `config/dev.yml` | Yes | Dev workspace, identities, storage paths, catalogs/schemas, job/pipeline names, source groups, gold joins, trigger states, result assertions, operational settings |
| `config/prod.yml` | Yes, through reviewed changes | Production equivalents of the dev settings |
| `config/sources.yml` | Yes | Actual source identifiers, schemas, file patterns, loading modes, keys, sequencing, transformations, quality rules, freshness SLAs |
| `config/notifications.yml` | Yes, with platform administrators | Logic App subscription/resource group, sender mailbox, Entra security-group name, workspace routes, and shared/separate application settings |
| `src/ingestion/sources/` | Yes | Each source's custom Python transformation logic |
| `sql/views/` | Yes | Persistent view names, referenced tables, projected columns, filters, and joins |
| `tests/` | Yes when behavior changes | Inputs and expected results for actual source transformations and processing contracts |
| `docs/` | Yes when contracts/procedures change | Agreed inputs, ownership, permissions, acceptance steps, and recovery procedures |
| `examples/` | When useful for testing | Clearly labeled synthetic fixtures matching the test contracts |

There are **two environment configuration files** and **one shared source-contract file**. Source-specific Python logic and view SQL are maintained separately. This project is not configured entirely through two files.

The optional `config/notifications.yml` is additional shared notification-infrastructure configuration. See [notifications.md](notifications.md) for the one-time identity/permission setup, deployment scripts, and security-group email behavior.

## 2. Repository structure

```text
.
├── config/
│   ├── dev.yml
│   ├── prod.yml
│   └── sources.yml
├── src/
│   ├── ingestion/
│   │   ├── sources/
│   │   │   ├── __init__.py
│   │   │   └── s1.py ... s6.py
│   │   └── shared framework modules
│   ├── pipelines/
│   │   └── group_pipeline.py
│   └── notebooks/
│       ├── prepare.py
│       ├── finalize.py
│       ├── validate.py
│       ├── report_rejections.py
│       ├── health.py
│       └── views.py
├── sql/
│   └── views/
│       └── source_s1.sql
├── scripts/
├── .github/
│   └── workflows/
│       ├── checks.yml
│       └── deploy.yml
├── tests/
├── examples/
│   ├── manifest.json
│   └── fixtures/
│       └── s1/ ... s6/
│           ├── data/
│           └── _manifests/
├── docs/
├── generated/
│   ├── resources.yml
│   └── runtime.json
├── databricks.yml
├── pyproject.toml
└── README.md
```

## 3. `config/`: environment and source settings

### `dev.yml` and `prod.yml`

Use the same source identifiers and application structure in both files, with environment-specific values.

| Configuration section | What developers/platform engineers configure |
|---|---|
| `environment`, `timezone` | Target environment and `Australia/Sydney` |
| `workspace` | Databricks workspace URL and stable bundle deployment root |
| `auth` | OIDC authentication route, tenant/subscription IDs, deployment service principal application ID, runtime application ID |
| `azure` | Existing Access Connector Azure resource ID; optional user-assigned managed identity resource ID |
| `unity_catalog` | Catalog, layer/control/reporting schema names, storage credential, external locations, admitted volume/storage URL, optional managed storage root |
| `delivery` | Confirmation of completed immutable publishing, file-event settings, file settle period, explicit event-provisioning opt-in |
| `permissions` | Operator and reader groups |
| `operations` | Retries/timeouts, failure recipients, health settings, bootstrap SQL warehouse, pending-metadata bounds, CDC retention, health/view job names |
| `source_paths` | Actual existing Azure landing directory for each configured source |
| `processing_groups` | Group IDs, member source IDs, job/pipeline names, readiness policy, trigger path/state, gold settings, SQL output assertions |

Keep credentials out of these files. Application IDs, Azure resource IDs, and workspace URLs identify resources; tokens/passwords do not belong in Git.

The GitHub deployment principal and Databricks runtime principal must be different, and runtime principals must not be shared between dev and prod. The Access Connector identity is the storage-access identity, not the GitHub login identity.

### Job and pipeline names

Names are configured per group, not hardcoded into the shared pipeline:

```yaml
# Illustrative excerpt, not a complete deployment configuration.
processing_groups:
  - id: customer_orders
    job_name: dev_ingest_customer_orders
    pipeline_name: dev_pipeline_customer_orders
    sources: [customers, orders]
    readiness_policy: all_members_ready
    gold_enabled: true
```

Production can use different display names. Keep a group's stable `id` when only renaming its job/pipeline display names. Changing IDs, deployment roots, catalogs, source ownership, or dataset names after deployment requires a migration review.

### `sources.yml`

This file describes shared source contracts. Replace `s1`–`s6` with your real source IDs when appropriate.

| Field | Required information |
|---|---|
| Source key under `sources` | Stable identifier such as `customers`; must match the Python module and both environment files |
| `mode` | `incremental`, `append`, or `snapshot` |
| `schema_ddl` | Actual input Parquet columns and Spark SQL data types |
| `delivery_mode` | `filename` for exactly one completed file per source/batch; `manifest` for an existing multi-file completion contract |
| `filename_regex`, `batch_id_group` | Pattern and capture-group index identifying the common batch from each source's filename |
| `batch_timestamp_format` | Python timestamp format for the captured batch identifier; confirm Sydney/DST handling |
| `freshness_seconds` | Positive agreed maximum time without a source delivery |
| `keys` | Business key columns for incremental current-state tables |
| `sequence_by` | Source record change sequence and deterministic tie-breaker, in ordering priority |
| `delete_expression` | SQL expression identifying source delete records, or `null` when deletes are not supplied |
| `ignore_null_updates` | Agreed null-update behavior; do not use it as a substitute for defining partial-update semantics |
| `select` | Simple SQL projection/cast expressions applied by the shared transformation helper |
| `expectations` | Named SQL conditions for actual business quality checks |
| `transformations_reviewed` | Set `true` only after implementing/reviewing the actual transformations |
| `event_keys` | Current append implementation requires this to remain empty; business-event deduplication needs an agreed retention contract and a framework extension |
| `empty_snapshot_policy` | Current implementation supports `reject` for snapshots |

For manifest delivery, remove or set unused filename settings to `null` rather than leaving unresolved placeholder strings. The existing manifest adapter expects the format shown in `examples/manifest.json`; another upstream format needs an adapter change.

Do not confuse a **file batch timestamp** with a **record change sequence**. Files in one group need a common logical batch identity; incremental records need reliable business change ordering. Capturing unrelated source extraction times does not establish a matching group batch.

## 4. `src/ingestion/sources/`: edit each source's transformations

This is the primary Python folder for application developers. The framework imports the module matching the configured source ID:

```text
sources.customers  ->  src/ingestion/sources/customers.py
sources.orders     ->  src/ingestion/sources/orders.py
```

Each module exposes `apply(frame, source)` and returns a transformed Spark DataFrame. For example, this illustrates structure only:

```python
from ingestion.transforms import transform


def apply(frame, source):
    result = transform(frame, source)
    # Add this source's reviewed DataFrame transformations here.
    return result
```

The helper applies the configured `select` expressions and preserves framework metadata. Custom logic can use supported DataFrame expressions to clean values, cast types, derive columns, and apply agreed business transformations.

Requirements for source code:

- Preserve ingestion metadata, including `_ingest_*` fields and `_rescued_data`.
- Keep keys, sequence fields, and delete-expression inputs available for incremental processing.
- Use deterministic logic compatible with the source's batch/streaming use. Avoid driver actions such as `collect()`/`count()` inside pipeline transformation functions.
- Do not start streams, write tables, create resources, call external systems, or extract source data here. The framework owns ingestion and publication.
- Do not hardcode workspace URLs, Azure credentials, catalogs, environment paths, or deployment resource names.
- Test transformations with representative inputs and independently defined expected output.

Leave `__init__.py` in place. It identifies the Python package; routine source onboarding does not require changes to it.

## 5. Other files directly under `src/ingestion/`: framework code

Routine source onboarding should not require editing these modules.

| Module | Purpose |
|---|---|
| `config.py` | Load/validate environment settings and runtime configuration |
| `readiness.py` | Parse delivery contracts, derive batch versions, match group members, define deterministic staging paths |
| `inventory.py` | Use Auto Loader to inventory files already in Azure into control Delta tables |
| `admission.py` | Handle readiness/admission decisions, rejections, and interrupted batches |
| `runtime.py` | Coordinate discovery, preflight validation, admission, completion ledger, and health checks |
| `runtime_names.py` | Construct shared runtime storage names/paths |
| `staging.py` | Copy complete admitted files to deterministic Azure staging paths and repair interrupted copies |
| `transforms.py` | Shared source dispatch, metadata preservation, nonempty snapshot protection, and configurable gold joins |
| `validation.py` | Execute configured result assertions after actual batch publication |
| `bootstrap.py` | Create or verify Unity Catalog objects and grants idempotently |
| `notebook_context.py` | Read notebook task parameters and runtime configuration |
| `views.py` | Load and execute versioned view SQL using environment substitutions |

Framework maintainers edit these when fixing a defect or adding behavior that configuration cannot express. Changes need regression tests and applicable workspace acceptance tests.

## 6. `src/pipelines/`: shared declarative datasets

`group_pipeline.py` creates the datasets for each configured group:

- Auto Loader bronze streaming tables reading admitted files.
- Incremental silver current-state tables through AUTO CDC.
- Append-only silver tables.
- Latest-complete-snapshot materialized views.
- Optional gold materialized view using the configured member joins.

**Do not edit this file for ordinary source transformations or resource renaming.** Edit source modules and configuration instead. New loading strategies, publication semantics, or unsupported pipeline behavior require framework changes here.

## 7. `src/notebooks/`: shared job tasks

These `.py` files are Databricks notebooks stored in source format. They are orchestration tasks, not one business-transformation notebook per source.

| Notebook | Purpose |
|---|---|
| `prepare.py` | Discover deliveries, verify group readiness, preflight transformations, stage complete batches, set readiness task value |
| `finalize.py` | Mark batches successful after their pipeline update succeeds |
| `validate.py` | Validate published business results and return integration evidence |
| `report_rejections.py` | Fail a separate alert task when outstanding rejected deliveries need attention |
| `health.py` | Check rejected/aged batches and stale/never-observed sources |
| `views.py` | Run the separate persistent-view deployment job |

Routine source onboarding requires no edits here. Workflow/task-contract changes are framework-maintainer work.

## 8. Gold transformations: where to edit

For supported gold processing, edit `processing_groups[].gold` in **both** environment files:

- Output table name and base source.
- Each additional member source and its join condition/type.
- Expected join relationship and unique-key checks.
- Explicit output expressions and quality expectations.

Update `sources` and the full join chain when changing from two members to four. Each source must have its own contract, Python module, and environment path.

The current implementation supports configured `one_to_one` and `many_to_one` relationships with supported SQL/DataFrame expressions. More complex gold logic, historical as-of semantics, or other relationships may require changes to `src/ingestion/transforms.py` or the shared pipeline. Configuration alone does not implement arbitrary business algorithms.

## 9. `sql/views/`: add or modify persistent views

Add `.sql` files here. The view job discovers all files matching `*.sql` directly in this folder and executes them in filename order. Use one view statement per file; use sortable prefixes when one view depends on another.

Supported environment placeholders are:

```text
{{catalog}}
{{silver_schema}}
{{gold_schema}}
{{views_schema}}
```

Example only:

```sql
CREATE OR REPLACE VIEW {{catalog}}.{{views_schema}}.customers AS
SELECT customer_id
FROM {{catalog}}.{{silver_schema}}.customers
```

Replace `source_s1.sql` when renaming its example source. Create referenced tables first, then run `deploy_views`. Ordinary views do not require refreshing after every data load.

## 10. `scripts/`: developer and CI/CD utilities

Developers normally run these scripts rather than modifying them.

| Script | Purpose |
|---|---|
| `render_bundle.py` | Generate bundle resources and runtime JSON from the selected environment |
| `validate_bundle_schema.py` | Check generated resource structure against the installed CLI schema without executing data processing |
| `bootstrap.py` | Run the idempotent UC bootstrap for a configured environment |
| `export_ci_environment.py` | Export nonsecret authentication settings for GitHub Actions |
| `run_dev_acceptance.py` | Execute every dev group and require actual processing plus passing output assertions |
| `deployment_record.py` | Record revision/configuration and dev-validation evidence |
| `verify_promotion.py` | Require successful validated-dev evidence for the production commit |
| `create_fixtures.py` | Generate synthetic Parquet/manifests locally; does not upload to Azure or extract source data |
| `check_group.py` | Validate a group ID against rendered runtime settings |

## 11. `.github/workflows/`: Enterprise deployment

Platform/DevOps engineers maintain these files. Source developers normally do not edit them for each new source.

- `checks.yml`: PR/local-style checks, tests, and dev/prod template schema validation.
- `deploy.yml`: OIDC service-principal authentication, bundle validation, bootstrap, deployment, mandatory dev acceptance, and revision-bound promotion evidence.

Configure GitHub Environments `dev`/`prod`, required production reviewers, protected branches, and OIDC trust in the enterprise systems. `DATABRICKS_RUNNER` selects an approved runner label. Set `GITHUB_ENTERPRISE_SERVER=true` for Enterprise Server artifact handling; leave it unset for Enterprise Cloud.

These GitHub administration settings are separate from source transformation configuration. Do not add tokens or passwords to workflow files.

## 12. `generated/`: never edit manually

| File | Automatically generated contents |
|---|---|
| `resources.yml` | Job and pipeline resource definitions for the selected environment |
| `runtime.json` | Resolved configuration read by deployed tasks and pipelines |

Regenerate after changing configuration:

```bash
python scripts/render_bundle.py --environment dev
```

For a separate prod checkout or after completing dev work:

```bash
python scripts/render_bundle.py --environment prod
```

Generation overwrites the files. Only one environment is rendered per working checkout at a time; GitHub Actions uses an isolated checkout for each deployment. Generated configuration is ignored by Git and recreated in CI.

## 13. `tests/`, `examples/`, and `docs/`

- `tests/`: local regression tests for configuration, grouping, admission/rejections, recovery safeguards, staging, inventory behavior, promotion, and validation. Add tests for real business transformations. Existing examples/tests reference S1–S6, so update those references and test fixtures when replacing these IDs.
- `tests/conftest.py`: shared example test configuration. Keep it aligned with actual source IDs and contracts as onboarding progresses.
- `examples/fixtures/<source>/data/`: synthetic Parquet inputs for examples/testing, not production data.
- `examples/fixtures/<source>/_manifests/`: synthetic completion manifests demonstrating optional manifest mode.
- `examples/manifest.json`: illustrates the supported manifest structure.
- `docs/required-inputs.md`: information needed before deployment.
- `docs/permissions.md`: Azure, Unity Catalog, service-principal, and networking prerequisites.
- `docs/operations.md`: runtime acceptance and recovery procedures.
- `docs/developer-guide.md`: this guide; update it when the structure/contracts change.

## 14. Root files and local working folders

| Location | Purpose / editing guidance |
|---|---|
| `README.md` | Project setup/architecture overview; update when behavior changes |
| `databricks.yml` | Bundle entrypoint, generated includes, file sync settings; normally maintained by platform engineers |
| `pyproject.toml` | Python packaging, dependencies, lint/test settings; edit when dependencies or project tooling change |
| `.gitignore` | Excludes generated outputs, local state, caches, and virtual environments |
| `.venv/` | Local Python environment; do not edit installed package files manually |
| `.databricks/` | CLI-generated bundle/local deployment state if created; do not manually edit or reset it as routine recovery |
| `__pycache__/`, `.pytest_cache/`, `.ruff_cache/` | Tool-generated caches; not source code or configuration |
| `integration-report.json`, `deployment-record.json` | Generated deployment/acceptance evidence; do not fabricate or edit to bypass promotion |

## 15. Checklist: replace S1 with a real source

Using `customers` as an illustrative identifier:

1. In `config/sources.yml`, replace `sources.s1` with `sources.customers`; supply the actual schema, delivery pattern, loading mode, record keys/sequences, null/delete semantics, quality rules, and freshness SLA.
2. Rename/add `src/ingestion/sources/customers.py`; retain the `apply(frame, source)` entrypoint and implement reviewed business transformations.
3. In **both** `dev.yml` and `prod.yml`, replace `source_paths.s1` and every group member reference with `customers`; update trigger paths and environment resource names as appropriate.
4. Update any gold source references/aliases and SQL views pointing to the old source. Published bronze/silver table names are derived from the source ID, so a source rename also changes those dataset names.
5. Update test configuration/fixtures and add expected-output tests. Supply each group's real `validation_assertions`: each query must return exactly one TRUE boolean. The supported assertion placeholders are `{{catalog}}`, `{{bronze}}`, `{{silver}}`, `{{gold}}`, `{{control}}`, and `{{views}}`.
6. Review transformations and set `transformations_reviewed: true`. Confirm the delivery contract, notification recipients, identities, permissions, and environment values.
7. Run local tests and regenerate the selected bundle. Submit the code/configuration through PR review and Enterprise CI/CD.
8. Provide complete dev batches already in Azure Storage for acceptance. Production promotion requires actual successful dev processing and passing result assertions for the same reviewed commit.

For an already deployed source, pause and plan the dataset/ownership/state migration before renaming its identifier or moving it between groups.

## 16. Checks before submitting a change

In an activated project Python environment:

```bash
ruff check .
ruff format --check .
pytest -q
python scripts/render_bundle.py --environment dev --template
python scripts/validate_bundle_schema.py
```

After completing all actual settings, run the renderer without `--template` for strict configuration validation. Workspace validation/deployment and data acceptance are performed through the authorized CI/CD workflow; local test/schema success is not production certification.

**Practical rule:** application developers usually edit `config/`, `src/ingestion/sources/`, `sql/views/`, and `tests/`. Framework/platform maintainers handle the shared runtime, pipelines, notebooks, deployment scripts, and workflows when capabilities need to change.
