from pathlib import Path

import pytest

from ingestion.config import load_project

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def config():
    value = load_project(ROOT, "dev", strict=False)
    value["workspace"].update(
        host="https://example.azuredatabricks.net",
        root_path="/Workspace/Users/deploy/file_ingestion/dev",
    )
    value["auth"].update(
        tenant_id="tenant",
        subscription_id="subscription",
        deployment_client_id="deploy",
        runtime_client_id="runtime",
    )
    value["azure"]["access_connector_id"] = "/subscriptions/test/accessConnectors/test"
    value["unity_catalog"]["catalog"] = "dev_catalog"
    value["permissions"] = {"reader_group": "readers", "operator_group": "operators"}
    value["operations"]["bootstrap_warehouse_id"] = "warehouse"
    value["operations"]["failure_emails"] = ["operations@example.com"]
    value["delivery"]["contract_confirmed"] = True
    for location in value["unity_catalog"]["external_locations"]:
        location["url"] = (
            location["url"].replace("<CONTAINER>", "container").replace("<ACCOUNT>", "account")
        )
    value["unity_catalog"]["staging_url"] = (
        "abfss://container@account.dfs.core.windows.net/admitted/dev"
    )
    value["source_paths"] = {
        key: path.replace("<CONTAINER>", "container").replace("<ACCOUNT>", "account")
        for key, path in value["source_paths"].items()
    }
    for source in value["sources"].values():
        source.update(
            schema_ddl="id LONG, sequence LONG, event_id STRING, operation STRING, payload STRING",
            transformations_reviewed=True,
            filename_regex=r"^source_(\d{8}_\d{6}[+-]\d{4})\.parquet$",
            batch_timestamp_format="%Y%m%d_%H%M%S%z",
            freshness_seconds=43200,
        )
        if source["mode"] == "incremental":
            source.update(keys=["id"], sequence_by=["sequence", "event_id"])
    for group in value["processing_groups"]:
        group["validation_assertions"] = ["SELECT true"]
        group["trigger"]["url"] = (
            group["trigger"]["url"]
            .replace("<CONTAINER>", "container")
            .replace("<ACCOUNT>", "account")
        )
        if group["gold_enabled"]:
            group["gold"].update(select=["s4.id", "s5.payload"])
            group["gold"]["joins"][0].update(condition="s4.id = s5.id", right_unique_keys=["id"])
    return value
