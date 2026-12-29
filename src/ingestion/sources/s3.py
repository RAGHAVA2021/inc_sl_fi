"""S3 transformation entrypoint. Supply reviewed business rules in config/sources.yml."""

from ingestion.transforms import transform


def apply(frame, source):
    return transform(frame, source)
