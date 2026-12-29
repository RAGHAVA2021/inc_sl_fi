"""Idempotent staging, tested independently from Spark and the pipeline API."""

from ingestion.readiness import DeliveryError, staging_relative


def copy_delivery(fs, origin_root, destination_root, delivery):
    for relative, expected_size in delivery.files:
        origin = origin_root.rstrip("/") + "/" + relative
        destination = destination_root.rstrip("/") + "/" + staging_relative(delivery, relative)
        parent, filename = destination.rsplit("/", 1)
        fs.mkdirs(parent)
        siblings = {item.path.rsplit("/", 1)[-1]: item for item in fs.ls(parent)}
        existing = siblings.get(filename)
        if existing and existing.size != expected_size:
            fs.rm(destination)
            existing = None
        if not existing and not fs.cp(origin, destination):
            raise DeliveryError(f"Could not stage {origin}")
        if fs.ls(destination)[0].size != expected_size:
            raise DeliveryError(f"Staged file size mismatch: {destination}")
