# Acceptance and recovery

## Release acceptance

Use complete files already in the isolated dev storage paths. Do not load from source systems or upload generated fixtures through the deployment workflow.

The GitHub Enterprise dev workflow runs every configured group, checks that each actually processed at least one batch, and executes its configured SQL assertions. Assertions must each return exactly one row containing one TRUE boolean. Use independently calculated expected values, not only row-count/nonempty checks, for transformations, CDC results, joins, and snapshots. Failed or skipped validation cannot generate a promotable artifact.

Verify these runtime scenarios before production approval:

1. S4 alone produces WAITING and no pipeline update; matching S5 permits processing. Repeat with a four-source group.
2. A duplicate notification/same file does not create duplicate append output. Legitimate events in different files follow the agreed append policy.
3. Source sequence ordering handles multiple updates, late events, configured deletes, and null/partial-update semantics.
4. Null keys, invalid quality rules, malformed manifests/filenames, and mismatched group versions produce persisted rejection/alerts without copying the rejected batch. Unrelated valid batches can continue.
5. Interrupted copying remains STAGED and is repaired before any pipeline task can run. Test retry after both staging and pipeline failures.
6. A custom S6 transformation that filters every row fails validation/publication and preserves the previous output. Test newer valid replacement and a late older snapshot.
7. Gold join output matches independently calculated results and rejects unexpected cardinality.
8. Test file events, initial catch-up, arrivals during active processing, trigger cooldowns, source freshness alerts, service principal run-as, and serverless private storage access.
9. Confirm real result assertions and failed-task notifications. Deploy ordinary views after initial table creation and verify reader permissions.

Local Python tests cannot substitute for these Databricks runtime tests.

## Rejections and review

- REJECTED means a delivery failed an explicit data/contract check before staging. Its original inventory and landing files remain available. New valid batches can continue, while the rejection alert task fails the group job and the health job also reports it.
- Deliver corrected input under a NEW immutable batch ID/version. Never overwrite a completed file/manifest. Review expected missing updates before accepting the correction.
- After investigating a rejection and recording the correction/reference, a UC operator may acknowledge the original row as SKIPPED, retaining the reason, operator identity, timestamp, and replacement batch reference in `details`. This is an operational acknowledgment, not a claim that its data was loaded.
- To acknowledge: pause the owning job's trigger, wait for all active/queued runs to stop, prevent manual/external competing runs, inspect the exact group/batch, and issue a narrowly scoped parameterized UPDATE restricted to `status = 'REJECTED'`. Record an audit reason. Reenable the trigger and run catch-up. Do not edit statuses concurrently with the owning job.
- REVIEW_REQUIRED represents unexpected code, permissions, or connectivity errors. Fix the cause and retry. If investigation confirms permanently corrupt input, an authorized operator can reject that unadmitted batch under the same paused/no-competing-runs procedure; never reject a batch with existing staged files without a separate state-recovery plan.
- STAGED may contain partially copied or already consumed files. It must not be automatically skipped/rejected. Preserve its manifests/files, repair the job, and retry. A changed/missing delivery for an interrupted batch stops further publication.
- Files whose columns or types do not match `schema_ddl` are REJECTED before staging, including columns that differ only by letter case. For an intended upstream change, update and review `schema_ddl` first, then redeliver under a new batch ID.
- A file that reuses an already SUCCEEDED batch ID is not loaded. It gets its own `late_<hash>` REJECTED row naming the source, file path and completed batch, which keeps its SUCCEEDED status. Redeliver under a new batch ID, then acknowledge the `late_` row.
- A batch whose version already belongs to another admitted batch is REJECTED; other batches continue.
- Malformed files with no recognizable batch ID receive an `invalid_<path-hash>` rejection identity. Correct them using a new path and acknowledge the invalid inventory entry only after review.

## Failures and replay

Job-level concurrency serializes each group. It is not a distributed lock against arbitrary manual notebooks/pipelines. Restrict those permissions and run ingestion through the owning job.

Pipeline failure may advance some silver tables; gold depends on the required silvers and is atomic per materialized view, not across every table. Retain ingestion state and retry the owning job. A successful pipeline followed by a failed finalizer can be repaired without resetting Auto Loader checkpoints.

Backfill uses unused immutable batch IDs/versions and real source record sequences. S6 retains the largest admitted snapshot version as current. Changing table ownership, source keys, sequence fields, dataset type, or catalog names requires a separately reviewed migration. Full refresh is disabled in resource/table settings; do not reset checkpoints or destroy production resources automatically.

Inventory tables, inventory checkpoints, batch ledger, admitted files, and pipeline checkpoints are a coupled recovery set. Do not prune one without a tested retention/recovery plan. A bounded pending backlog error requires a controlled backfill; it does not justify increasing driver memory blindly.

The hourly health job reports rejections, aged incomplete batches, and stale/never-observed sources using configured freshness SLAs. Use business-appropriate freshness windows covering weekends/holidays; calendar-specific monitoring requires an explicit extension if a fixed elapsed-time SLA is insufficient.

Rollback redeploys reviewed code/configuration; it does not reverse applied data. Verify Delta retention, recovery objectives, backup permissions, and manual recovery procedures before production.
