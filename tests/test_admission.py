import pytest
from test_readiness import delivery

from ingestion.admission import admit_batches, plan_candidates
from ingestion.readiness import DeliveryError, plan_batches


def batches():
    return plan_batches(["s4"], [delivery(), delivery(batch="b2", version=2)])[0]


def test_rejected_delivery_does_not_block_next_valid_batch():
    records, copies = [], []

    def validate(batch):
        if batch.batch_id == "b1":
            raise DeliveryError("invalid business key")

    ready = admit_batches(
        batches(),
        {},
        validate,
        lambda b: copies.append(b.batch_id),
        lambda b, status, details: records.append((b.batch_id, status)),
        lambda b: None,
    )
    assert ready and copies == ["b2"]
    assert records == [("b1", "REJECTED"), ("b2", "STAGED")]


def test_interrupted_admission_cannot_be_rejected_and_ignored():
    records, copies = [], []

    def validate(batch):
        raise DeliveryError("partial admission requires recovery")

    with pytest.raises(DeliveryError):
        admit_batches(
            batches(),
            {"b1": {"status": "STAGED"}},
            validate,
            copies.append,
            lambda b, status, details: records.append(status),
            lambda b: None,
        )
    assert records == ["STAGED"] and not copies


def test_staging_failure_never_returns_ready():
    records = []

    def stage(batch):
        raise OSError("copy interrupted")

    with pytest.raises(OSError):
        admit_batches(
            batches(),
            {},
            lambda b: None,
            stage,
            lambda b, status, details: records.append(status),
            lambda b: None,
        )
    assert records == ["STAGED"]


def test_infrastructure_errors_require_review_instead_of_silent_rejection():
    records = []

    def validate(batch):
        raise PermissionError("storage unavailable")

    with pytest.raises(PermissionError):
        admit_batches(
            batches(),
            {},
            validate,
            lambda b: None,
            lambda b, status, details: records.append(status),
            lambda b: None,
        )
    assert records == ["REVIEW_REQUIRED"]


def test_bad_group_version_is_isolated_from_later_complete_group():
    rejected = []
    rows = [
        delivery("s4"),
        delivery("s5", version=9),
        delivery("s4", "b2", 2),
        delivery("s5", "b2", 2),
    ]
    ready, waiting = plan_candidates(
        ["s4", "s5"], rows, {}, lambda batch, reason: rejected.append(batch.batch_id)
    )
    assert rejected == ["b1"] and [batch.batch_id for batch in ready] == ["b2"]
    assert not waiting


def test_bad_interrupted_group_version_cannot_be_skipped():
    with pytest.raises(DeliveryError):
        plan_candidates(
            ["s4", "s5"],
            [delivery("s4"), delivery("s5", version=9)],
            {"b1": {"status": "STAGED"}},
            lambda batch, reason: None,
        )


def version_conflict(batch):
    if batch.batch_id == "b1":
        raise DeliveryError("batch_version already assigned")


def test_version_conflict_is_rejected_without_blocking_later_batches():
    records, copies = [], []
    ready = admit_batches(
        batches(),
        {},
        lambda b: None,
        lambda b: copies.append(b.batch_id),
        lambda b, status, details: records.append((b.batch_id, status)),
        version_conflict,
    )
    assert ready and copies == ["b2"]
    assert records == [("b1", "REJECTED"), ("b2", "STAGED")]


def test_version_conflict_on_interrupted_batch_still_stops_the_group():
    records = []
    with pytest.raises(DeliveryError):
        admit_batches(
            batches(),
            {"b1": {"status": "STAGED"}},
            lambda b: None,
            lambda b: None,
            lambda b, status, details: records.append((b.batch_id, status)),
            version_conflict,
        )
    assert records == [("b1", "STAGED")]
