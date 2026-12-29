"""Batch admission state machine, independent of Spark for failure/recovery tests."""

from ingestion.readiness import Batch, DeliveryError, plan_batches


def plan_candidates(members, deliveries, previous, reject):
    """Reject malformed complete batches individually; preserve unrelated ready work."""
    grouped = {}
    for delivery in deliveries:
        grouped.setdefault(delivery.batch_id, []).append(delivery)
    ready, waiting = [], {}
    for bid, rows in grouped.items():
        try:
            batches, missing = plan_batches(members, rows)
        except DeliveryError as error:
            if previous.get(bid, {}).get("status") == "STAGED":
                raise
            reject(Batch(bid, min(r.version for r in rows), tuple(rows)), str(error))
            continue
        ready.extend(batches)
        waiting.update(missing)
    return sorted(ready, key=lambda b: b.version), waiting


def admit_batches(batches, previous, validate, stage, record, check_version):
    admitted = 0
    for batch in batches:
        interrupted = previous.get(batch.batch_id, {}).get("status") == "STAGED"
        try:
            check_version(batch)  # A version conflict rejects this batch, not the whole group.
            validate(batch)
        except DeliveryError as error:
            if interrupted:
                record(batch, "STAGED", {"reason": str(error), "requires_review": True})
                raise  # Partial admitted files cannot safely be ignored by a later update.
            record(batch, "REJECTED", {"reason": str(error), "requires_review": True})
            continue
        except Exception as error:
            record(
                batch,
                "STAGED" if interrupted else "REVIEW_REQUIRED",
                {"error_type": type(error).__name__, "requires_review": True},
            )
            raise  # Never classify credentials/network/code failures as invalid data.
        record(
            batch,
            "STAGED",
            {
                "sources": [d.source for d in batch.deliveries],
                # Identifies the exact admitted deliveries, so later arrivals can be detected.
                "deliveries": {d.source: d.fingerprint for d in batch.deliveries},
            },
        )
        stage(batch)  # Failure propagates; the pipeline must not start with partial staging.
        admitted += 1
    return admitted > 0
