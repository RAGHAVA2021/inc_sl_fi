"""Idempotent UC bootstrap. Existing mismatches are errors, never overwritten."""

from __future__ import annotations

import time

from ingestion.config import sql_name


def ensure(get, create, matches, label):
    from databricks.sdk.errors import AlreadyExists, NotFound

    try:
        existing = get()
    except NotFound:
        try:
            create()
        except AlreadyExists:
            pass  # Re-read and verify a concurrent creator's configuration.
        existing = get()
    if not matches(existing):
        raise ValueError(f"Existing {label} conflicts with configuration; manual review required")
    return existing


def execute_sql(client, warehouse, statement):
    response = client.statement_execution.execute_statement(
        warehouse_id=warehouse, statement=statement, wait_timeout="50s"
    )
    deadline = time.monotonic() + 300
    while response.status.state.value in {"PENDING", "RUNNING"}:
        if time.monotonic() > deadline:
            client.statement_execution.cancel_execution(response.statement_id)
            raise TimeoutError("Bootstrap SQL exceeded five minutes")
        time.sleep(1)
        response = client.statement_execution.get_statement(response.statement_id)
    if response.status.state.value != "SUCCEEDED":
        raise RuntimeError(f"Bootstrap SQL failed: {response.status.error}")


def bootstrap(client, config):
    from databricks.sdk.errors import NotFound
    from databricks.sdk.service.catalog import (
        AzureManagedIdentityRequest,
        PermissionsChange,
        Privilege,
        VolumeType,
    )

    uc = config["unity_catalog"]
    # Catalogs are provisioned by administrators; fail before changing other objects.
    try:
        catalog = client.catalogs.get(uc["catalog"])
    except NotFound:
        raise ValueError(
            f"Catalog {uc['catalog']} must already exist and be accessible; bootstrap does not create catalogs"
        ) from None
    if uc.get("managed_storage_root") and (catalog.storage_root or "").rstrip("/") != uc[
        "managed_storage_root"
    ].rstrip("/"):
        raise ValueError(
            f"Existing catalog {uc['catalog']} conflicts with configured managed storage"
        )
    identity = config["azure"]
    credential = uc["storage_credential"]
    ensure(
        lambda: client.storage_credentials.get(credential),
        lambda: client.storage_credentials.create(
            credential,
            azure_managed_identity=AzureManagedIdentityRequest(
                access_connector_id=identity["access_connector_id"],
                managed_identity_id=identity.get("managed_identity_id"),
            ),
        ),
        lambda value: value.azure_managed_identity is not None
        and value.azure_managed_identity.access_connector_id == identity["access_connector_id"]
        and value.azure_managed_identity.managed_identity_id == identity.get("managed_identity_id"),
        f"storage credential {credential}",
    )
    runtime = config["auth"]["runtime_client_id"]

    def grant(kind, name, principal, privileges):
        client.grants.update(
            kind, name, changes=[PermissionsChange(principal=principal, add=privileges)]
        )

    for location in uc["external_locations"]:
        ensure(
            lambda loc=location: client.external_locations.get(loc["name"]),
            lambda loc=location: client.external_locations.create(
                loc["name"],
                loc["url"],
                credential,
                read_only=loc["read_only"],
                enable_file_events=config["delivery"]["enable_file_events_on_create"]
                if loc.get("file_events_required")
                else False,
            ),
            lambda value, loc=location: value.url.rstrip("/") == loc["url"].rstrip("/")
            and value.credential_name == credential
            and bool(value.read_only) == loc["read_only"],
            f"external location {location['name']}",
        )
        existing_location = client.external_locations.get(location["name"])
        if location.get("file_events_required") and not existing_location.enable_file_events:
            raise ValueError(
                f"Enable managed file events on {location['name']} using approved Azure RBAC before deployment"
            )
        result = client.storage_credentials.validate(
            storage_credential_name=credential, url=location["url"], read_only=location["read_only"]
        )
        checks = result.results or []
        if (
            not checks
            or not any(item.result and item.result.value == "PASS" for item in checks)
            or any(item.result is None or item.result.value == "FAIL" for item in checks)
        ):
            raise RuntimeError(f"Storage access validation failed for {location['name']}: {result}")
        grant("external_location", location["name"], runtime, [Privilege.READ_FILES])
        # The identity configuring file-arrival triggers also needs read access.
        grant(
            "external_location",
            location["name"],
            config["auth"]["deployment_client_id"],
            [Privilege.READ_FILES],
        )
        if not location["read_only"]:
            grant("external_location", location["name"], runtime, [Privilege.WRITE_FILES])

    grant("catalog", uc["catalog"], runtime, [Privilege.USE_CATALOG])
    for layer in ["bronze", "silver", "gold", "control", "views"]:
        full = f"{uc['catalog']}.{uc[layer]}"
        ensure(
            lambda name=full: client.schemas.get(name),
            lambda name=uc[layer]: client.schemas.create(name, uc["catalog"]),
            lambda value: True,
            f"schema {full}",
        )
        grant(
            "schema",
            full,
            runtime,
            [
                Privilege.USE_SCHEMA,
                Privilege.CREATE_TABLE,
                Privilege.CREATE_MATERIALIZED_VIEW,
                Privilege.SELECT,
                Privilege.MODIFY,
            ],
        )
    volume = f"{uc['catalog']}.{uc['control']}.{uc['staging_volume']}"
    ensure(
        lambda: client.volumes.read(volume),
        lambda: client.volumes.create(
            uc["catalog"],
            uc["control"],
            uc["staging_volume"],
            VolumeType.EXTERNAL,
            storage_location=uc["staging_url"],
        ),
        lambda value: value.volume_type == VolumeType.EXTERNAL
        and value.storage_location.rstrip("/") == uc["staging_url"].rstrip("/"),
        f"volume {volume}",
    )
    grant("volume", volume, runtime, [Privilege.READ_VOLUME, Privilege.WRITE_VOLUME])
    for layer in ["silver", "gold", "views"]:
        group = config["permissions"]["reader_group"]
        grant("catalog", uc["catalog"], group, [Privilege.USE_CATALOG])
        grant(
            "schema",
            f"{uc['catalog']}.{uc[layer]}",
            group,
            [Privilege.USE_SCHEMA, Privilege.SELECT],
        )
    table = sql_name(f"{uc['catalog']}.{uc['control']}.batches")
    execute_sql(
        client,
        config["operations"]["bootstrap_warehouse_id"],
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            group_id STRING NOT NULL, batch_id STRING NOT NULL, batch_version BIGINT NOT NULL,
            fingerprint STRING NOT NULL, status STRING NOT NULL, owner_run_id STRING,
            details STRING, first_seen TIMESTAMP, updated_at TIMESTAMP
        ) USING DELTA
        TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
    """,
    )
    # The deployment identity creates the table; explicitly grant runtime access.
    grant(
        "table",
        f"{uc['catalog']}.{uc['control']}.batches",
        runtime,
        [Privilege.SELECT, Privilege.MODIFY],
    )
