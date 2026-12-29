"""Serverless notebook runtime: manifest discovery, admission, and batch ledger."""

from __future__ import annotations

import hashlib
import json

from ingestion.config import sql_name
from ingestion.inventory import inventory_table, update_inventory
from ingestion.readiness import Delivery, DeliveryError, filename_delivery
from ingestion.runtime_names import staging_root
from ingestion.staging import copy_delivery


def table_name(config):
    uc = config["unity_catalog"]
    return f"{uc['catalog']}.{uc['control']}.batches"


def parse_row(config, source_id, row):
    source = config["sources"][source_id]
    if source["delivery_mode"] == "manifest":
        return Delivery.parse(row.manifest, source_id)
    root = config["source_paths"][source_id].rstrip("/") + "/"
    if not row.file_path.startswith(root):
        raise DeliveryError(f"{source_id}: inventory path is outside its configured root")
    return filename_delivery(
        source_id,
        row.raw_batch_id,
        row.file_path,
        row.size_bytes,
        source,
        row.file_path[len(root) :],
    )


def is_admitted(config, source_id, row):
    """True only when this inventory row is the delivery its batch actually loaded."""
    admitted = json.loads(row.admitted_details or "{}").get("deliveries", {}).get(source_id)
    try:
        return admitted is not None and parse_row(config, source_id, row).fingerprint == admitted
    except (DeliveryError, ValueError, KeyError, TypeError):
        return False


def record_late_files(spark, config, group, source_id):
    """Alert on files reusing a completed batch ID; they are never loaded or silently ignored.

    Each file gets its own REJECTED ledger row, so the completed batch keeps its status and
    operators can acknowledge the late file through the normal rejection procedure.
    """
    from pyspark.sql import functions as F

    ledger = spark.table(table_name(config)).filter(F.col("group_id") == group["id"])
    completed = ledger.filter(F.col("status") == "SUCCEEDED").select(
        "batch_id", F.col("details").alias("admitted_details")
    )
    known = ledger.select(F.col("batch_id").alias("late_id"))
    inventory = spark.table(inventory_table(config, source_id))
    repeated = inventory.groupBy("batch_id").count().filter("count > 1").select("batch_id")
    rows = (
        inventory.join(repeated, "batch_id")
        .join(completed, "batch_id")
        .withColumn(
            "late_id",
            F.concat(F.lit("late_"), F.sha2(F.concat(F.lit(f"{source_id}|"), "file_path"), 256)),
        )
        .join(known, "late_id", "left_anti")
        .orderBy(F.col("discovered_at").desc())
        .limit(config["operations"]["max_pending_files"])
        .collect()
    )
    for row in rows:
        if is_admitted(config, source_id, row):
            continue
        merge_state(
            spark,
            config,
            group["id"],
            row.late_id,
            0,
            hashlib.sha256(row.file_path.encode()).hexdigest(),
            "REJECTED",
            "discovery",
            {
                "source": source_id,
                "file_path": row.file_path,
                "completed_batch_id": row.batch_id,
                "reason": "File arrived for an already completed batch and was not loaded; "
                "redeliver it under a new batch ID",
            },
        )


def discover(spark, dbutils, config, group):
    """Discover only pending inventory metadata; Auto Loader maintains file discovery state."""
    from pyspark.sql import functions as F

    terminal = (
        spark.table(table_name(config))
        .filter(
            (F.col("group_id") == group["id"])
            & F.col("status").isin("SUCCEEDED", "REJECTED", "SKIPPED")
        )
        .select("batch_id")
    )
    results = []
    for sid in group["sources"]:
        if not update_inventory(spark, config, group, sid):
            continue
        record_late_files(spark, config, group, sid)
        pending = (
            spark.table(inventory_table(config, sid))
            .join(terminal, "batch_id", "left_anti")
            .filter(
                F.col("modified_at").cast("long")
                <= F.current_timestamp().cast("long") - config["delivery"]["settle_seconds"]
            )
        )
        limit = config["operations"]["max_pending_files"]
        rows = pending.limit(limit + 1).collect()
        if len(rows) > limit:
            raise DeliveryError(
                f"{sid}: pending backlog exceeds max_pending_files; run a reviewed bounded backfill"
            )
        for row in rows:
            try:
                results.append(parse_row(config, sid, row))
            except (DeliveryError, ValueError, KeyError, TypeError) as error:
                interrupted = (
                    spark.table(table_name(config))
                    .filter(
                        (F.col("group_id") == group["id"])
                        & (F.col("batch_id") == row.batch_id)
                        & (F.col("status") == "STAGED")
                    )
                    .limit(1)
                    .count()
                )
                if interrupted:
                    raise DeliveryError(
                        "Invalid inventory belongs to an interrupted staged batch; manual recovery required"
                    ) from error
                merge_state(
                    spark,
                    config,
                    group["id"],
                    row.batch_id,
                    0,
                    hashlib.sha256(row.file_path.encode()).hexdigest(),
                    "REJECTED",
                    "discovery",
                    {"source": sid, "file_path": row.file_path, "reason": str(error)},
                )
    # A rejected member makes the whole group batch ineligible in this run as well.
    if results:
        rejected = {
            row.batch_id
            for row in spark.table(table_name(config))
            .filter(
                (F.col("group_id") == group["id"])
                & F.col("status").isin("REJECTED", "SKIPPED")
                & F.col("batch_id").isin(*{d.batch_id for d in results})
            )
            .select("batch_id")
            .collect()
        }
        results = [d for d in results if d.batch_id not in rejected]
    return results


def merge_state(spark, config, group_id, batch_id, version, fingerprint, status, run_id, details):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    incoming = (
        spark.createDataFrame(
            [(group_id, batch_id, version, fingerprint, status, run_id, json.dumps(details))],
            "group_id STRING, batch_id STRING, batch_version LONG, fingerprint STRING, status STRING, owner_run_id STRING, details STRING",
        )
        .withColumn("first_seen", F.current_timestamp())
        .withColumn("updated_at", F.current_timestamp())
    )
    target = DeltaTable.forName(spark, table_name(config))
    values = {key: f"s.{key}" for key in incoming.columns if key != "first_seen"}
    target.alias("t").merge(
        incoming.alias("s"), "t.group_id = s.group_id AND t.batch_id = s.batch_id"
    ).whenMatchedUpdate(set=values).whenNotMatchedInsertAll().execute()


def prepare(spark, dbutils, config, group, run_id):
    """Only this group's serialized job may call prepare or run its pipeline."""
    from pyspark.sql import functions as F

    deliveries = discover(spark, dbutils, config, group)
    previous = {
        row.batch_id: row.asDict()
        for row in spark.table(table_name(config))
        .filter(
            (F.col("group_id") == group["id"])
            & ~F.col("status").isin("SUCCEEDED", "REJECTED", "SKIPPED")
        )
        .limit(config["operations"]["max_pending_files"] + 1)
        .collect()
    }
    if len(previous) > config["operations"]["max_pending_files"]:
        raise DeliveryError("Pending control backlog exceeds the configured bound")
    from ingestion.admission import plan_candidates

    batches, waiting = plan_candidates(
        group["sources"],
        deliveries,
        previous,
        lambda batch, reason: merge_state(
            spark,
            config,
            group["id"],
            batch.batch_id,
            batch.version,
            batch.fingerprint,
            "REJECTED",
            run_id,
            {"reason": reason, "requires_review": True},
        ),
    )
    available = {batch.batch_id: batch for batch in batches}
    # Do not let an operator's manifest deletion conceal an interrupted admission.
    for bid, row in previous.items():
        if row["status"] == "STAGED" and bid not in available:
            raise DeliveryError(f"Interrupted batch {bid} no longer has complete manifests")
    for bid, missing in waiting.items():
        if previous.get(bid, {}).get("status") in {"STAGED", "SUCCEEDED"}:
            raise DeliveryError(f"Previously complete batch {bid} lost member manifests")
        merge_state(
            spark,
            config,
            group["id"],
            bid,
            0,
            "waiting",
            "WAITING",
            run_id,
            {"missing_sources": missing},
        )
    for batch in batches:
        old = previous.get(batch.batch_id)
        if old and old["status"] != "WAITING" and old["fingerprint"] != batch.fingerprint:
            raise DeliveryError(f"Immutable batch changed: {batch.batch_id}")
    pending = [
        batch for batch in batches if previous.get(batch.batch_id, {}).get("status") != "SUCCEEDED"
    ]
    from ingestion.admission import admit_batches

    def check_version(batch):
        if (
            spark.table(table_name(config))
            .filter(
                (F.col("group_id") == group["id"])
                & (F.col("batch_id") != batch.batch_id)
                & (F.col("batch_version") == batch.version)
                # Never-admitted rows do not own a version; counting them could block the owner.
                & ~F.col("status").isin("WAITING", "REJECTED", "SKIPPED")
            )
            .limit(1)
            .count()
        ):
            raise DeliveryError("A batch_version was already assigned to a different batch_id")

    def record(batch, status, details):
        merge_state(
            spark,
            config,
            group["id"],
            batch.batch_id,
            batch.version,
            batch.fingerprint,
            status,
            run_id,
            details,
        )

    def stage(batch):
        for delivery in batch.deliveries:
            copy_delivery(
                dbutils.fs,
                config["source_paths"][delivery.source],
                staging_root(config, group["id"]),
                delivery,
            )

    return admit_batches(
        pending,
        previous,
        lambda batch: validate_batch(spark, dbutils, config, batch),
        stage,
        record,
        check_version,
    )


def finalize(spark, config, group_id, run_id):
    # This task has an ALL_SUCCESS dependency on the pipeline update.
    spark.sql(
        f"""UPDATE {sql_name(table_name(config))}
        SET status = 'SUCCEEDED', updated_at = current_timestamp()
        WHERE group_id = :group_id AND owner_run_id = :run_id AND status = 'STAGED'
    """,
        args={"group_id": group_id, "run_id": run_id},
    )


def check_health(spark, config):
    from pyspark.sql import functions as F

    age = config["operations"]["readiness_timeout_minutes"] * 60
    stale = (
        spark.table(table_name(config))
        .filter(
            (F.col("status") == "REJECTED")
            | (
                ~F.col("status").isin("SUCCEEDED", "SKIPPED")
                & (F.col("first_seen").cast("long") < F.current_timestamp().cast("long") - age)
            )
        )
        .select("group_id", "batch_id", "status", "details")
        .limit(100)
        .collect()
    )
    missing = []
    for sid, source in config["sources"].items():
        table = inventory_table(config, sid)
        if not spark.catalog.tableExists(table):
            missing.append(f"{sid}: no inventory/no delivery observed")
            continue
        latest = spark.table(table).agg(F.max("modified_at").alias("latest")).first().latest
        from datetime import datetime, timezone

        if (
            latest is None
            or datetime.now(timezone.utc).timestamp()
            - latest.replace(tzinfo=timezone.utc).timestamp()
            > source["freshness_seconds"]
        ):
            missing.append(f"{sid}: delivery freshness SLA exceeded")
    if stale or missing:
        raise RuntimeError(f"Batch alerts: {[r.asDict() for r in stale]}; source alerts: {missing}")


def read_delivery(spark, source_id, schema_ddl, files):
    """Read like the bronze Auto Loader and reject anything its rescued-data check would fail.

    The pipeline cannot skip a staged file, so schema drift must be caught before staging.
    """
    from pyspark.sql import functions as F

    def read(ddl):
        return spark.read.schema(ddl).option("rescuedDataColumn", "_rescued_data").parquet(*files)

    raw = read(schema_ddl)
    declared = set(raw.columns) - {"_rescued_data"}
    for path in files:
        # Exact-case comparison: Auto Loader also rescues columns that differ only by case.
        unexpected = sorted(set(spark.read.parquet(path).columns) - declared)
        if unexpected:
            raise DeliveryError(f"{source_id}: columns not in schema_ddl {unexpected}: {path}")
    if "_rescued_data" not in raw.columns:
        raw = read(f"{schema_ddl}, _rescued_data STRING")
    if raw.filter(F.col("_rescued_data").isNotNull()).limit(1).count():
        raise DeliveryError(f"{source_id}: data does not match the types in schema_ddl")
    return raw


def validate_batch(spark, dbutils, config, batch):
    """Identical source transform dispatch to pipeline execution; no writes."""
    from pyspark.sql import functions as F

    for delivery in batch.deliveries:
        source = config["sources"][delivery.source]
        files = []
        for relative, expected_size in delivery.files:
            origin = config["source_paths"][delivery.source].rstrip("/") + "/" + relative
            listed = dbutils.fs.ls(origin)
            if len(listed) != 1 or listed[0].isDir() or listed[0].size != expected_size:
                raise DeliveryError(f"Missing/incomplete source file: {origin}")
            files.append(origin)
        # Parse Parquet, run business transforms, and reject null/ambiguous CDC keys before copying.
        from ingestion.transforms import apply_source

        raw = read_delivery(spark, delivery.source, source["schema_ddl"], files)
        raw = (
            raw.select("*", F.col("_metadata.file_path").alias("_ingest_file_path"))
            .withColumn("_ingest_source", F.lit(delivery.source))
            .withColumn("_ingest_at", F.current_timestamp())
            .withColumn("_ingest_batch_id", F.lit(batch.batch_id))
            .withColumn("_ingest_batch_version", F.lit(batch.version))
        )
        transformed = apply_source(raw, delivery.source, source, validate_metadata=True)
        required = source["keys"] + source["sequence_by"]
        for column in required:
            if transformed.filter(F.col(column).isNull()).limit(1).count():
                raise DeliveryError(f"{delivery.source}: null {column}")
        if source["mode"] == "incremental":
            ambiguous = transformed.groupBy(*required).count().filter("count > 1").limit(1).count()
            if ambiguous:
                raise DeliveryError(
                    f"{delivery.source}: duplicate key+sequence; resolve ties upstream"
                )
        for name, expression in source["expectations"].items():
            if transformed.filter(~F.coalesce(F.expr(expression), F.lit(False))).limit(1).count():
                raise DeliveryError(f"{delivery.source}: expectation {name} failed")
        if source["mode"] == "snapshot" and not transformed.limit(1).count():
            raise DeliveryError("Empty snapshot rejected; previous successful contents retained")
