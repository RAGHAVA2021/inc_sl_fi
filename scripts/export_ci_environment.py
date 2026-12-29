"""Read auth settings from authoritative config; export only nonsecret fields."""

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ingestion.config import load_project  # noqa: E402


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--environment", choices=["dev", "prod"], required=True)
    args = parser.parse_args()
    config = load_project(ROOT, args.environment)
    auth = config["auth"]
    values = {
        "DATABRICKS_HOST": config["workspace"]["host"],
        "DATABRICKS_AUTH_TYPE": auth["mode"],
        "INGESTION_AUTH_MODE": auth["mode"],
        "INGESTION_AZURE_CLIENT_ID": auth["deployment_client_id"],
        "INGESTION_AZURE_TENANT_ID": auth["tenant_id"],
        "INGESTION_AZURE_SUBSCRIPTION_ID": auth["subscription_id"],
        "INGESTION_NOTIFICATIONS_ENABLED": str(
            config.get("notifications", {}).get("enabled", False)
        ).lower(),
    }
    if auth["mode"] == "github-oidc":
        values["DATABRICKS_CLIENT_ID"] = auth["deployment_client_id"]
    if any("\n" in str(value) or "\r" in str(value) for value in values.values()):
        raise ValueError("Environment values cannot contain newlines")
    with Path(os.environ["GITHUB_ENV"]).open("a") as handle:
        handle.write("".join(f"{key}={value}\n" for key, value in values.items()))


if __name__ == "__main__":
    main()
