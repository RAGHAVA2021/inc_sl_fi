import json

import pytest

from ingestion.readiness import Delivery, DeliveryError, plan_batches, staging_relative


def manifest(source="s4", batch="b1", version=1, **overrides):
    return json.dumps(
        {
            "source": source,
            "batch_id": batch,
            "batch_version": version,
            "complete": True,
            "files": [{"path": "date/file.parquet", "size_bytes": 100}],
            **overrides,
        }
    )


def delivery(source="s4", batch="b1", version=1):
    return Delivery.parse(manifest(source, batch, version), source)


def test_waits_for_both_matching_members():
    ready, waiting = plan_batches(["s4", "s5"], [delivery()])
    assert not ready and waiting == {"b1": ["s5"]}
    ready, waiting = plan_batches(["s4", "s5"], [delivery(), delivery("s5")])
    assert len(ready) == 1 and not waiting


def test_four_sources_need_every_member_without_code_changes():
    members = ["a", "b", "c", "d"]
    ready, waiting = plan_batches(members, [delivery(s) for s in members[:-1]])
    assert not ready and waiting == {"b1": ["d"]}
    assert len(plan_batches(members, [delivery(s) for s in members])[0]) == 1


def test_old_files_do_not_satisfy_new_batch():
    ready, waiting = plan_batches(["s4", "s5"], [delivery("s4", "b2", 2), delivery("s5")])
    assert not ready and len(waiting) == 2


def test_batch_versions_must_match():
    with pytest.raises(DeliveryError, match="mismatched"):
        plan_batches(["s4", "s5"], [delivery(), delivery("s5", version=2)])


def test_duplicate_notifications_are_idempotent():
    assert len(plan_batches(["s4"], [delivery(), delivery()])[0]) == 1


def test_changed_completed_manifest_rejected():
    changed = Delivery.parse(manifest(files=[{"path": "other.parquet", "size_bytes": 100}]), "s4")
    with pytest.raises(DeliveryError, match="modified"):
        plan_batches(["s4"], [delivery(), changed])


@pytest.mark.parametrize(
    "path",
    [
        "../x.parquet",
        "/x.parquet",
        "abfss://x.parquet",
        "a\\x.parquet",
        "x.json",
        "x.parquet?token=secret",
    ],
)
def test_manifest_paths_cannot_escape_source(path):
    with pytest.raises(DeliveryError):
        Delivery.parse(manifest(files=[{"path": path, "size_bytes": 1}]), "s4")


def test_incomplete_or_empty_manifest_rejected():
    for overrides in [{"complete": False}, {"files": []}, {"batch_version": True}]:
        with pytest.raises(DeliveryError):
            Delivery.parse(manifest(**overrides), "s4")


def test_batches_sorted_by_explicit_version_including_late_arrival():
    result, _ = plan_batches(["s4"], [delivery(batch="b2", version=2), delivery()])
    assert [batch.version for batch in result] == [1, 2]


def test_batch_version_reuse_rejected():
    with pytest.raises(DeliveryError, match="share"):
        plan_batches(["s4"], [delivery(), delivery(batch="other")])


def test_staging_preserves_directory_and_batch_identity():
    assert (
        staging_relative(delivery(), "date/file.parquet")
        == "s4/batch=b1/version=1/date/file.parquet"
    )
