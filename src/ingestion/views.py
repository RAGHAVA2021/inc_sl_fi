"""Deploy versioned ordinary views independently of data refreshes."""

from ingestion.config import sql_name


def deploy_views(spark, config, directory):
    uc = config["unity_catalog"]
    replacements = {
        "catalog": sql_name(uc["catalog"]),
        "silver_schema": sql_name(uc["silver"]),
        "gold_schema": sql_name(uc["gold"]),
        "views_schema": sql_name(uc["views"]),
    }
    for path in sorted(directory.glob("*.sql")):
        statement = path.read_text()
        for key, value in replacements.items():
            statement = statement.replace("{{" + key + "}}", value)
        if "{{" in statement:
            raise ValueError(f"Unresolved SQL placeholders in {path.name}")
        spark.sql(statement)
