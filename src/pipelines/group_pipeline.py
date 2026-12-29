"""One configured pipeline per group; only admitted complete batches reach Auto Loader."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark import pipelines as dp  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from ingestion.config import runtime_config  # noqa: E402
from ingestion.runtime import staging_root  # noqa: E402
from ingestion.transforms import apply_source, join_gold, require_nonempty  # noqa: E402

CONFIG = runtime_config(spark.conf.get("project.config_path"))
GROUP = next(
    g for g in CONFIG["processing_groups"] if g["id"] == spark.conf.get("project.group_id")
)
UC = CONFIG["unity_catalog"]
PROPERTIES = {
    "delta.enableChangeDataFeed": "true",
    "delta.enableRowTracking": "true",
    "pipelines.reset.allowed": "false",
}


def name(layer, sid):
    return f"{UC['catalog']}.{UC[layer]}.{sid}"


def define_source(sid):
    source = CONFIG["sources"][sid]

    def apply_transform(frame, source):
        return apply_source(frame, sid, source)

    bronze, silver = name("bronze", sid), name("silver", sid)

    @dp.table(name=bronze, table_properties=PROPERTIES)
    @dp.expect_all_or_fail(
        {"batch_id_present": "_ingest_batch_id <> ''", "no_rescued_data": "_rescued_data IS NULL"}
    )
    def raw():
        frame = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("rescuedDataColumn", "_rescued_data")
            .option("pathGlobFilter", "*.parquet")
            # batch=/version= staging directories are parsed below, not added as data columns.
            .option("cloudFiles.partitionColumns", "")
            .schema(source["schema_ddl"])
            .load(staging_root(CONFIG, GROUP["id"]) + "/" + sid)
        )
        return (
            frame.select("*", F.col("_metadata.file_path").alias("_ingest_file_path"))
            .withColumn("_ingest_source", F.lit(sid))
            .withColumn("_ingest_at", F.current_timestamp())
            .withColumn(
                "_ingest_batch_id", F.regexp_extract("_ingest_file_path", r"/batch=([^/]+)/", 1)
            )
            .withColumn(
                "_ingest_batch_version",
                F.regexp_extract("_ingest_file_path", r"/version=(\d+)/", 1).cast("long"),
            )
        )

    required = source["keys"] + source["sequence_by"]
    checks = {**source["expectations"], **{f"nonnull_{c}": f"`{c}` IS NOT NULL" for c in required}}
    if source["mode"] == "incremental":
        changes = f"{sid}_changes"

        @dp.temporary_view(name=changes)
        @dp.expect_all_or_fail(checks)
        def transformed():
            return apply_transform(spark.readStream.table(bronze), source)

        dp.create_streaming_table(
            name=silver,
            table_properties={
                **PROPERTIES,
                "pipelines.cdc.tombstoneGCThresholdInSeconds": str(
                    CONFIG["operations"]["tombstone_gc_seconds"]
                ),
            },
        )
        dp.create_auto_cdc_flow(
            target=silver,
            source=changes,
            keys=source["keys"],
            sequence_by=F.struct(*[F.col(c) for c in source["sequence_by"]]),
            stored_as_scd_type=1,
            apply_as_deletes=F.expr(source["delete_expression"])
            if source.get("delete_expression")
            else None,
            ignore_null_updates=source.get("ignore_null_updates", False),
            except_column_list=["_rescued_data"],
        )
    elif source["mode"] == "append":

        @dp.table(name=silver, table_properties=PROPERTIES)
        @dp.expect_all_or_fail(checks)
        def appended():
            return apply_transform(spark.readStream.table(bronze), source)
    else:

        @dp.materialized_view(name=silver, table_properties=PROPERTIES)
        @dp.expect_all_or_fail(checks)
        def replacement():
            all_rows = spark.read.table(bronze)
            latest = all_rows.agg(F.max("_ingest_batch_version").alias("_latest_version"))
            snapshot = all_rows.join(
                latest, all_rows._ingest_batch_version == latest._latest_version
            ).drop("_latest_version")
            # Only the newest complete nonempty snapshot is published; never historical union.
            return require_nonempty(apply_transform(snapshot, source))


for source_id in GROUP["sources"]:
    define_source(source_id)

if GROUP["gold_enabled"]:

    @dp.materialized_view(name=name("gold", GROUP["gold"]["table"]), table_properties=PROPERTIES)
    @dp.expect_all_or_fail(GROUP["gold"]["expectations"])
    def gold():
        frames = {sid: spark.read.table(name("silver", sid)) for sid in GROUP["sources"]}
        return join_gold(frames, GROUP["gold"])
