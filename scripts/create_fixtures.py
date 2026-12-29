"""Create LOCAL synthetic Parquet fixtures; never connects to or extracts a real source."""

import argparse
import json
from pathlib import Path


def main():
    import pyarrow as pa
    import pyarrow.parquet as pq

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("/tmp/ingestion-fixtures"))
    args = parser.parse_args()
    for sid in ["s1", "s2", "s3", "s4", "s5", "s6"]:
        for version in [1, 2]:
            root = args.output / sid
            data = root / "data" / f"example_batch_{version}.parquet"
            data.parent.mkdir(parents=True, exist_ok=True)
            table = pa.Table.from_pylist(
                [
                    {
                        "id": 1,
                        "sequence": version,
                        "event_id": f"{sid}-{version}-1",
                        "operation": "U",
                        "payload": f"value_{version}",
                    },
                    {
                        "id": 2,
                        "sequence": version,
                        "event_id": f"{sid}-{version}-2",
                        "operation": "D" if version == 2 else "U",
                        "payload": "second",
                    },
                ]
            )
            pq.write_table(table, data)
            manifest = {
                "source": sid,
                "batch_id": f"batch_{version}",
                "batch_version": version,
                "complete": True,
                "files": [{"path": str(data.relative_to(root)), "size_bytes": data.stat().st_size}],
            }
            markers = root / "_manifests"
            markers.mkdir(exist_ok=True)
            (markers / f"batch_{version}.json").write_text(json.dumps(manifest, indent=2))
    print(f"Wrote illustrative fixtures to {args.output}; these are not your business schema.")


if __name__ == "__main__":
    main()
