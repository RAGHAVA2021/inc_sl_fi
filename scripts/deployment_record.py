import hashlib
import json
import os
from pathlib import Path


def main():
    config = json.loads(Path("generated/runtime.json").read_text())
    record = {
        "commit": os.environ["GITHUB_SHA"],
        "environment": config["environment"],
        "config_sha256": hashlib.sha256(Path("generated/runtime.json").read_bytes()).hexdigest(),
        "integration_validated": False,
    }
    if config["environment"] == "dev":
        report = json.loads(Path("integration-report.json").read_text())
        if report["commit"] != record["commit"] or report["environment"] != "dev":
            raise ValueError("Integration evidence does not match the deployment revision")
        expected = {group["id"] for group in config["processing_groups"]}
        if {group["group_id"] for group in report["groups"]} != expected:
            raise ValueError("Missing group integration evidence")
        record.update(integration_validated=True, groups=report["groups"])
    print(json.dumps(record, indent=2))


if __name__ == "__main__":
    main()
