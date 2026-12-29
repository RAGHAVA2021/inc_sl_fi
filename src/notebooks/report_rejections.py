# Databricks notebook source
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent))
# Jobs can use a different cwd: derive the synced source root from the config path.
dbutils.widgets.text("config_path", "")
config_path = dbutils.widgets.get("config_path")
sys.path.insert(0, str(Path(config_path).parents[1] / "src"))

from ingestion.notebook_context import context

config, group, run_id = context(dbutils)
spark.conf.set("spark.sql.session.timeZone", "UTC")

from pyspark.sql import functions as F

from ingestion.runtime import table_name

if group is None:
    raise ValueError("Unknown group")
rejected = (
    spark.table(table_name(config))
    .filter((F.col("group_id") == group["id"]) & (F.col("status") == "REJECTED"))
    .select("batch_id", "details")
    .limit(100)
    .collect()
)
if rejected:
    raise ValueError(f"Rejected batches require review: {[row.asDict() for row in rejected]}")
