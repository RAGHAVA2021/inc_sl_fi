"""Create configured UC objects; run explicitly before bundle deployment."""

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ingestion.bootstrap import bootstrap  # noqa: E402
from ingestion.config import load_project  # noqa: E402


def main():
    from databricks.sdk import WorkspaceClient

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", choices=["dev", "prod"], required=True)
    args = parser.parse_args()
    config = load_project(ROOT, args.environment)
    client = WorkspaceClient(host=config["workspace"]["host"])
    bootstrap(client, config)
    print("Bootstrap complete; matching existing objects preserved.")


if __name__ == "__main__":
    main()
