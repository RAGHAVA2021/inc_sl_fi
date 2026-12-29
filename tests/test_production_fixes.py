import importlib.util
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from ingestion.config import ConfigError, placeholder_paths, validate
from ingestion.readiness import DeliveryError, filename_delivery, version_from_batch
from ingestion.transforms import apply_source
from ingestion.validation import validate_outputs


def test_sql_comparison_operators_are_not_placeholders(config):
    config["sources"]["s1"]["expectations"] = {"range": "amount < 100 AND amount > 0"}
    validate(config)
    assert not list(placeholder_paths({"sql": "amount < 100 AND amount > 0"}))
    assert list(placeholder_paths({"sql": "<MISSING_SQL>"})) == ["sql"]
    assert list(placeholder_paths({"sql": "<GOLD_JOIN_USING_s4_AND_s5>"})) == ["sql"]


@pytest.mark.parametrize("field", ["contract", "notification", "health", "freshness", "assertions"])
def test_required_production_controls(config, field):
    if field == "contract":
        config["delivery"]["contract_confirmed"] = False
    elif field == "notification":
        config["operations"]["failure_emails"] = []
    elif field == "health":
        config["operations"]["health_pause_status"] = "PAUSED"
    elif field == "freshness":
        config["sources"]["s1"]["freshness_seconds"] = 0
    else:
        config["processing_groups"][0]["validation_assertions"] = []
    with pytest.raises(ConfigError):
        validate(config)


def test_filename_delivery_uses_matching_batch_identity(config):
    source = config["sources"]["s1"]
    a = filename_delivery("s1", "20261229_090000+1100", "a.parquet", 100, source, "a.parquet")
    b = filename_delivery("s2", "20261229_090000+1100", "b.parquet", 100, source, "b.parquet")
    assert a.batch_id == b.batch_id and a.version == b.version
    assert "+" not in a.batch_id


@pytest.mark.parametrize("timestamp", ["20260405_023000", "20261004_023000"])
def test_ambiguous_and_nonexistent_sydney_times_fail(timestamp):
    with pytest.raises(DeliveryError, match="Sydney"):
        version_from_batch(timestamp, "%Y%m%d_%H%M%S")


def test_explicit_offsets_resolve_dst_ordering():
    first = version_from_batch("20260405_023000+1100", "%Y%m%d_%H%M%S%z")
    second = version_from_batch("20260405_023000+1000", "%Y%m%d_%H%M%S%z")
    assert second - first == 3600 * 1_000_000


def test_same_source_dispatch_preserves_custom_transform(monkeypatch):
    module = ModuleType("ingestion.sources.custom")
    received = []
    frame = SimpleNamespace(columns=["id", "_ingest_source", "_rescued_data"])

    def apply(value, source):
        received.append(value)
        return SimpleNamespace(columns=value.columns + ["custom_business_column"])

    module.apply = apply
    monkeypatch.setitem(sys.modules, "ingestion.sources.custom", module)
    result = apply_source(frame, "custom", {}, validate_metadata=True)
    assert received == [frame] and "custom_business_column" in result.columns
    module.apply = lambda value, source: SimpleNamespace(columns=["id"])
    with pytest.raises(ValueError, match="metadata"):
        apply_source(frame, "custom", {}, validate_metadata=True)


class AssertionSpark:
    def __init__(self, count=1, rejected=0, result=None):
        self.count = count
        self.rejected = rejected
        self.result = [[True]] if result is None else result

    def sql(self, statement, args=None):
        if "owner_run_id" in statement:
            return SimpleNamespace(first=lambda: SimpleNamespace(n=self.count))
        if "REJECTED" in statement:
            return SimpleNamespace(first=lambda: SimpleNamespace(n=self.rejected))
        return SimpleNamespace(take=lambda n: self.result)


@pytest.mark.parametrize(
    "count,rejected,result",
    [
        (0, 0, [[True]]),
        (1, 1, [[True]]),
        (1, 0, [[False]]),
        (1, 0, [[1]]),
        (1, 0, []),
        (1, 0, [[True], [True]]),
    ],
)
def test_integration_verification_cannot_pass_without_evidence(config, count, rejected, result):
    with pytest.raises(ValueError):
        validate_outputs(
            AssertionSpark(count, rejected, result), config, config["processing_groups"][0], "42"
        )


def test_valid_integration_verification_returns_evidence(config):
    report = validate_outputs(AssertionSpark(), config, config["processing_groups"][0], "42")
    assert report["processed_batches"] == 1 and report["assertions_passed"] == 1


def test_promotion_rejects_unverified_or_wrong_revision_records():
    path = Path(__file__).resolve().parents[1] / "scripts/verify_promotion.py"
    spec = importlib.util.spec_from_file_location("verify", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    record = {
        "commit": "abc",
        "environment": "dev",
        "integration_validated": True,
        "groups": [{"processed_batches": 1, "assertions_passed": 2}],
    }
    assert module.approved_record(record, "abc")
    assert not module.approved_record(record, "other")
    record["integration_validated"] = False
    assert not module.approved_record(record, "abc")
