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

from ingestion.runtime import prepare

if group is None:
    raise ValueError("Unknown processing group")
ready = prepare(spark, dbutils, config, group, run_id)
dbutils.jobs.taskValues.set(key="ready", value="true" if ready else "false")
