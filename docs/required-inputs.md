# Inputs required before deployment

- Actual six source names and Parquet schemas, including column data types.
- Transformation mappings and source-specific quality rules. The generated modules provide extension points; they cannot infer your business logic.
- S1/S2/S4/S5 primary keys, change sequence, stable tie-breaker, delete encoding, full versus partial rows, null behavior, maximum lateness.
- S3 repeated-event policy; stable event ID and retention scope if cross-file deduplication is desired.
- S6 snapshot completeness marker, empty snapshot policy, delivery frequency, validation thresholds.
- Actual landing paths, existing completion-marker/manifest format, immutable-file guarantees, cross-source batch identity/version, initial historical backlog, retention periods.
- Gold join keys/type, cardinality, projected columns, transformations, current-state versus point-in-time requirement. List all group members.
- Filename Sydney timestamp pattern/offset if parsed timestamp metadata is desired. It is not used as an automatic change sequence.
- Dev/prod hosts, catalogs, schemas, external-location URLs/names, admitted staging URL, workspace deployment paths, SQL warehouse IDs.
- Access Connector resource IDs and optional user-assigned managed identity IDs. Existing Azure subscription/tenant IDs and storage/network setup.
- Deployment and runtime application IDs (runtime must differ from deployment and be unique per environment), runtime entitlements/permissions, operator and reader groups. Confirm if workspaces share a metastore; keep environment objects distinct.
- Confirm which existing OIDC route is configured, Enterprise Cloud versus Server, trusted issuer/audience/subject, runner labels, private endpoint connectivity, production reviewers, approved action SHAs.
- Failure notification recipients, freshness/missing-delivery SLAs, manifest-retention limits, storage budgets for admitted-file copies.

No source-system connection, extraction schedule, extraction credentials, or extraction implementation is needed.

Updated implementation inputs:
- Choose filename mode (one completed file per source/batch) or an existing multi-file manifest contract. Filename mode does not require upstream manifests.
- Supply each filename capture regex, capture index, timestamp format and common batch mapping; confirm completed immutable publishing and offset/DST handling.
- Confirm managed file events on the landing external locations and approved Azure event/queue permissions.
- Supply positive freshness SLAs and operational notification recipients. Health monitoring must be enabled.
- Supply group SQL output assertions returning exactly one TRUE boolean; all groups must have fresh complete dev acceptance data before a release can produce a validated-dev artifact.
- Confirm GitHub Enterprise runner label and permission to use the pinned action commits; choose existing Azure OIDC (`azure-cli`) or existing Databricks federation (`github-oidc`).
