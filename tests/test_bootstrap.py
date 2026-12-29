from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from databricks.sdk.errors import AlreadyExists, NotFound, PermissionDenied

from ingestion.bootstrap import bootstrap, ensure


def test_bootstrap_repeated_execution_skips_matching_object():
    calls = []
    value = SimpleNamespace(url="abfss://expected")
    for _ in range(2):
        assert (
            ensure(
                lambda: value, lambda: calls.append(1), lambda obj: obj.url == value.url, "location"
            )
            == value
        )
    assert not calls


def test_bootstrap_creates_once_and_handles_concurrent_creation():
    state = []

    def get():
        if not state:
            raise NotFound("missing")
        return state[0]

    def create():
        state.append("expected")
        raise AlreadyExists("another creator completed")

    assert ensure(get, create, lambda value: value == "expected", "location") == "expected"


def test_bootstrap_does_not_ignore_conflict_or_permission_error():
    with pytest.raises(ValueError, match="conflicts"):
        ensure(lambda: "wrong URL", lambda: None, lambda value: False, "location")

    def denied():
        raise PermissionDenied("not allowed")

    with pytest.raises(PermissionDenied):
        ensure(denied, lambda: None, lambda value: True, "location")


def test_missing_catalog_fails_before_provisioning_other_resources(config):
    client = MagicMock()
    client.catalogs.get.side_effect = NotFound("missing")
    with pytest.raises(ValueError, match="must already exist"):
        bootstrap(client, config)
    client.catalogs.create.assert_not_called()
    client.storage_credentials.get.assert_not_called()
    client.grants.update.assert_not_called()


def test_existing_catalog_is_reused_and_schemas_and_grants_are_still_provisioned(config):
    from databricks.sdk.service.catalog import VolumeType

    client = MagicMock()
    uc = config["unity_catalog"]
    client.catalogs.get.return_value = SimpleNamespace(storage_root=None)
    client.storage_credentials.get.return_value = SimpleNamespace(
        azure_managed_identity=SimpleNamespace(**config["azure"])
    )
    client.external_locations.get.side_effect = lambda name: SimpleNamespace(
        **next(loc for loc in uc["external_locations"] if loc["name"] == name),
        credential_name=uc["storage_credential"],
        enable_file_events=True,
    )
    client.storage_credentials.validate.return_value = SimpleNamespace(
        results=[SimpleNamespace(result=SimpleNamespace(value="PASS"))]
    )
    schemas = {}

    def get_schema(name):
        if name not in schemas:
            raise NotFound("missing schema")
        return schemas[name]

    def create_schema(name, catalog):
        schemas[f"{catalog}.{name}"] = SimpleNamespace()

    client.schemas.get.side_effect = get_schema
    client.schemas.create.side_effect = create_schema
    client.volumes.read.return_value = SimpleNamespace(
        volume_type=VolumeType.EXTERNAL, storage_location=uc["staging_url"]
    )
    client.statement_execution.execute_statement.return_value = SimpleNamespace(
        status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"))
    )
    bootstrap(client, config)
    client.catalogs.create.assert_not_called()
    assert client.schemas.create.call_count == 5
    assert client.grants.update.call_count > 0
