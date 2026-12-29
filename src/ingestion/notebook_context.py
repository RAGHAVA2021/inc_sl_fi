"""Parameter handling shared by deployed serverless notebooks."""

from ingestion.config import runtime_config


def context(dbutils):
    for key in ["config_path", "group_id", "run_id"]:
        dbutils.widgets.text(key, "")
    config = runtime_config(dbutils.widgets.get("config_path"))
    gid = dbutils.widgets.get("group_id")
    group = next((g for g in config["processing_groups"] if g["id"] == gid), None)
    return config, group, dbutils.widgets.get("run_id")
