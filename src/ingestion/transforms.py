"""Pure DataFrame transformation entrypoints. Business rules are configuration supplied."""

METADATA_COLUMNS = (
    "_ingest_file_path",
    "_ingest_source",
    "_ingest_at",
    "_ingest_batch_id",
    "_ingest_batch_version",
    "_rescued_data",
)


def transform(frame, source):
    if not source["transformations_reviewed"]:
        raise ValueError("Supply and review this source's business transformations before running")
    result = frame.selectExpr(*source["select"])
    # Explicit selects must preserve metadata (use original columns in a single projection).
    if source["select"] != ["*"]:
        result = frame.selectExpr(*source["select"], *METADATA_COLUMNS)
    return result


def apply_source(frame, source_id, source, *, validate_metadata=False):
    """The SAME reviewed source function is used in preflight and the pipeline."""
    from importlib import import_module

    result = import_module(f"ingestion.sources.{source_id}").apply(frame, source)
    # Schema inspection belongs in job preflight, not declarative dataset functions.
    if validate_metadata:
        required = {c for c in frame.columns if c.startswith("_ingest_") or c == "_rescued_data"}
        missing = required - set(result.columns)
        if missing:
            raise ValueError(
                f"{source_id}: transformation removed required metadata: {sorted(missing)}"
            )
    return result


def require_nonempty(frame):
    """Make an empty snapshot fail during publication, including after custom transforms."""
    from pyspark.sql import functions as F

    stats = frame.agg(F.count(F.lit(1)).alias("_ingest_snapshot_count"))
    checked = stats.join(frame, F.lit(True), "left")
    return checked.withColumn(
        "_ingest_snapshot_nonempty",
        F.when(F.col("_ingest_snapshot_count") > 0, F.lit(True)).otherwise(
            F.raise_error(F.lit("Empty transformed snapshot; prior publication retained"))
        ),
    ).drop("_ingest_snapshot_count")


def join_gold(frames, gold):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    def unique(frame, keys):
        if not keys:
            raise ValueError("Unique join keys must be supplied for the configured cardinality")
        return frame.withColumn(
            "_ingest_join_count", F.count(F.lit(1)).over(Window.partitionBy(*keys))
        )

    result = frames[gold["base_source"]].alias(gold["base_source"])
    for index, join in enumerate(gold["joins"]):
        sid = join["source"]
        right = unique(frames[sid], join["right_unique_keys"]).alias(sid)
        condition = F.expr(join["condition"])
        # Guard is used in the predicate, so the optimizer cannot prune it as an unused column.
        guard = F.when(F.col(f"{sid}._ingest_join_count") <= 1, F.lit(True)).otherwise(
            F.raise_error(F.lit(f"Unexpected join multiplication on {sid}"))
        )
        if join["relationship"] == "one_to_one":
            # Keys are expressions on the existing joined aliases.
            count = F.count(F.lit(1)).over(
                Window.partitionBy(*[F.expr(k) for k in join["left_unique_keys"]])
            )
            column = f"_ingest_left_count_{index}"
            if not join["left_unique_keys"]:
                raise ValueError("one_to_one requires left_unique_keys")
            result = result.withColumn(column, count)
            guard = guard & F.when(F.col(column) <= 1, F.lit(True)).otherwise(
                F.raise_error(F.lit("Unexpected duplicate left join keys"))
            )
        result = result.join(right, condition & guard, join["how"])
    return result.selectExpr(*gold["select"])
