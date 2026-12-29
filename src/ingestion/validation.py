"""Business-result assertions executed on Databricks after successful publication."""

from ingestion.config import sql_name


def validate_outputs(spark, config, group, run_id):
    from ingestion.runtime import table_name

    count = (
        spark.sql(
            f"SELECT count(*) AS n FROM {sql_name(table_name(config))} WHERE group_id = :group_id "
            "AND owner_run_id = :run_id AND status = 'SUCCEEDED'",
            args={"group_id": group["id"], "run_id": run_id},
        )
        .first()
        .n
    )
    if count < 1:
        raise ValueError(
            "Integration verification requires an actually processed batch, not a skipped run"
        )
    rejected = (
        spark.sql(
            f"SELECT count(*) AS n FROM {sql_name(table_name(config))} WHERE group_id = :group_id AND status = 'REJECTED'",
            args={"group_id": group["id"]},
        )
        .first()
        .n
    )
    if rejected:
        raise ValueError("Resolve/acknowledge rejected batches before accepting this group")
    uc = config["unity_catalog"]
    for statement in group["validation_assertions"]:
        for key in ["catalog", "bronze", "silver", "gold", "control", "views"]:
            statement = statement.replace("{{" + key + "}}", sql_name(uc[key]))
        rows = spark.sql(statement).take(2)
        if len(rows) != 1 or len(rows[0]) != 1 or rows[0][0] is not True:
            raise ValueError(f"{group['id']}: SQL assertion must return exactly one TRUE boolean")
    return {
        "group_id": group["id"],
        "run_id": str(run_id),
        "processed_batches": count,
        "assertions_passed": len(group["validation_assertions"]),
    }
