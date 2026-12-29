"""Auto Loader inventories files ALREADY in ADLS; no source extraction or uploads."""

from ingestion.runtime_names import staging_root


def inventory_table(config, source_id):
    uc = config["unity_catalog"]
    return f"{uc['catalog']}.{uc['control']}.inventory_{source_id}"


def update_inventory(spark, config, group, source_id):
    try:
        _update_inventory(spark, config, group, source_id)
    except Exception as error:
        condition = getattr(error, "getCondition", None) or getattr(error, "getErrorClass", None)
        if condition is not None and condition() == "PATH_NOT_FOUND":
            return False  # Another member can arrive before this source's first directory/file.
        raise  # Permission, connectivity, and unexpected errors must fail visibly.
    return True


def _update_inventory(spark, config, group, source_id):
    from pyspark.sql import functions as F

    source = config["sources"][source_id]
    root = config["source_paths"][source_id].rstrip("/")
    state = staging_root(config, group["id"]) + f"/_control/inventory/{source_id}"
    reader = (
        spark.readStream.format("cloudFiles")
        .option(
            "cloudFiles.useManagedFileEvents",
            str(config["delivery"]["use_managed_file_events"]).lower(),
        )
        .option("cloudFiles.schemaLocation", state + "/schema")
        .option("cloudFiles.partitionColumns", "")
    )
    if source["delivery_mode"] == "filename":
        raw = (
            reader.option("cloudFiles.format", "binaryFile")
            .option("pathGlobFilter", "*.parquet")
            .schema("path STRING, modificationTime TIMESTAMP, length LONG, content BINARY")
            .load(root)
        )
        frame = raw.select(
            F.col("path").alias("file_path"),
            F.col("length").alias("size_bytes"),
            F.col("modificationTime").alias("modified_at"),
            F.lit(None).cast("string").alias("manifest"),
        )
        frame = frame.withColumn(
            "batch_id",
            F.regexp_extract(
                F.regexp_extract("file_path", r"([^/]+)$", 1),
                source["filename_regex"],
                source["batch_id_group"],
            ),
        )
    else:
        raw = (
            reader.option("cloudFiles.format", "text")
            .schema("value STRING")
            .option("wholetext", True)
            .option("pathGlobFilter", "*.json")
            .load(root + "/_manifests")
        )
        frame = raw.select(
            F.col("_metadata.file_path").alias("file_path"),
            F.col("_metadata.file_size").alias("size_bytes"),
            F.col("_metadata.file_modification_time").alias("modified_at"),
            F.col("value").alias("manifest"),
        )
        frame = frame.withColumn("batch_id", F.get_json_object("manifest", "$.batch_id"))
    frame = (
        frame.withColumn("raw_batch_id", F.col("batch_id"))
        .withColumn("batch_id", F.regexp_replace(F.regexp_replace("batch_id", ":", ""), r"\+", "p"))
        .withColumn(
            "batch_id",
            F.when(
                F.col("batch_id").isNull() | (F.col("batch_id") == ""),
                F.concat(F.lit("invalid_"), F.sha2("file_path", 256)),
            ).otherwise(F.col("batch_id")),
        )
        .withColumn("discovered_at", F.current_timestamp())
    )
    query = (
        frame.writeStream.option("checkpointLocation", state + "/checkpoint")
        .trigger(availableNow=True)
        .toTable(inventory_table(config, source_id))
    )
    query.awaitTermination()
