"""Pure manifest and group planning rules. No source extraction occurs here."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import PurePosixPath
from zoneinfo import ZoneInfo


class DeliveryError(ValueError):
    pass


def version_from_batch(batch_id, timestamp_format, timezone_name="Australia/Sydney"):
    parsed = datetime.strptime(batch_id, timestamp_format)
    if parsed.tzinfo is None:
        zone = ZoneInfo(timezone_name)
        candidates = [parsed.replace(tzinfo=zone, fold=f) for f in (0, 1)]
        valid = [
            v
            for v in candidates
            if v.astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None) == parsed
        ]
        if not valid or len({v.utcoffset() for v in valid}) > 1:
            raise DeliveryError(
                "Ambiguous/nonexistent Sydney batch time: supply an explicit UTC offset"
            )
        parsed = valid[0]
    return int(parsed.astimezone(timezone.utc).timestamp() * 1_000_000)


def filename_delivery(source_id, batch_id, path, length, source, relative):
    if not batch_id:
        raise DeliveryError(
            f"{source_id}: filename does not match the configured batch pattern: {path}"
        )
    version = version_from_batch(batch_id, source["batch_timestamp_format"])
    # Colons and offsets in timestamps are encoded for stable safe staging directories.
    safe_id = batch_id.replace(":", "").replace("+", "p")
    return Delivery.parse(
        json.dumps(
            {
                "source": source_id,
                "batch_id": safe_id,
                "batch_version": version,
                "complete": True,
                "files": [{"path": relative, "size_bytes": length}],
            }
        ),
        source_id,
    )


@dataclass(frozen=True)
class Delivery:
    source: str
    batch_id: str
    version: int
    files: tuple[tuple[str, int], ...]
    fingerprint: str

    @classmethod
    def parse(cls, raw: str, expected_source: str):
        value = json.loads(raw)
        if value["source"] != expected_source or value.get("complete") is not True:
            raise DeliveryError("Manifest source mismatch or delivery incomplete")
        batch = value["batch_id"]
        if not isinstance(batch, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", batch):
            raise DeliveryError("batch_id must contain only letters, digits, '_' and '-'")
        version = value["batch_version"]
        if isinstance(version, bool) or not isinstance(version, int) or not 0 <= version < 2**63:
            raise DeliveryError("batch_version must be a nonnegative signed 64-bit integer")
        files = []
        for item in value["files"]:
            path = item["path"]
            parts = PurePosixPath(path).parts
            if (
                not path
                or path.startswith("/")
                or ".." in parts
                or ":" in path
                or "\\" in path
                or "//" in path
                or "?" in path
                or "#" in path
                or not path.endswith(".parquet")
            ):
                raise DeliveryError(f"Unsafe/non-Parquet relative path: {path}")
            size = item["size_bytes"]
            if isinstance(size, bool) or not isinstance(size, int) or size <= 0:
                raise DeliveryError("Manifest files must have a positive integer size_bytes")
            files.append((path, size))
        if not files or len({f[0] for f in files}) != len(files):
            raise DeliveryError("A delivery needs a nonempty list of unique files")
        files.sort()
        canonical = json.dumps([expected_source, batch, version, files], separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        return cls(expected_source, batch, version, tuple(files), digest)


@dataclass(frozen=True)
class Batch:
    batch_id: str
    version: int
    deliveries: tuple[Delivery, ...]

    @property
    def fingerprint(self):
        return hashlib.sha256("".join(d.fingerprint for d in self.deliveries).encode()).hexdigest()


def plan_batches(members: list[str], deliveries: list[Delivery]) -> tuple[list[Batch], dict]:
    """Match explicit batch IDs AND versions. Local filename time is never an ordering key."""
    by_batch = {}
    for delivery in deliveries:
        if delivery.source not in members:
            raise DeliveryError(f"Unexpected member {delivery.source}")
        rows = by_batch.setdefault(delivery.batch_id, {})
        previous = rows.get(delivery.source)
        if previous and previous.fingerprint != delivery.fingerprint:
            raise DeliveryError("A completed manifest was modified")
        rows[delivery.source] = delivery
    ready, waiting, versions = [], {}, {}
    for batch_id, rows in by_batch.items():
        absent = sorted(set(members) - rows.keys())
        if absent:
            waiting[batch_id] = absent
            continue
        if len({d.version for d in rows.values()}) != 1:
            raise DeliveryError(f"{batch_id}: members have mismatched batch_version values")
        version = next(iter(rows.values())).version
        if version in versions and versions[version] != batch_id:
            raise DeliveryError("Different batch IDs share a batch_version")
        versions[version] = batch_id
        ready.append(Batch(batch_id, version, tuple(rows[s] for s in sorted(members))))
    return sorted(ready, key=lambda batch: batch.version), waiting


def staging_relative(delivery: Delivery, path: str) -> str:
    # Preserve the full relative filename; do not collapse files to basenames.
    return f"{delivery.source}/batch={delivery.batch_id}/version={delivery.version}/{path}"
