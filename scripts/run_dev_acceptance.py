"""Mandatory dev processing and assertion evidence, authenticated as CI service principal."""

import json
import os
import subprocess
from datetime import timedelta
from pathlib import Path


def main():
    from databricks.sdk import WorkspaceClient

    config = json.loads(Path("generated/runtime.json").read_text())
    if config["environment"] != "dev":
        raise SystemExit("Acceptance runner must use the isolated dev environment")
    summary = json.loads(
        subprocess.check_output(
            ["databricks", "bundle", "summary", "--target", "dev", "--output", "json"], text=True
        )
    )
    client = WorkspaceClient(host=config["workspace"]["host"])
    evidence = []
    for group in config["processing_groups"]:
        job_id = int(summary["resources"]["jobs"][group["id"]]["id"])
        run = client.jobs.run_now(job_id=job_id).result(
            timeout=timedelta(seconds=config["operations"]["timeout_seconds"] + 300)
        )
        if run.state.result_state.value != "SUCCESS":
            raise RuntimeError(f"{group['id']}: dev processing did not succeed")
        task = next((task for task in run.tasks if task.task_key == "validate"), None)
        if (
            task is None
            or task.state.result_state is None
            or task.state.result_state.value != "SUCCESS"
        ):
            raise RuntimeError(
                f"{group['id']}: no executed output validation; supply complete dev input batches"
            )
        output = client.jobs.get_run_output(task.run_id)
        report = json.loads(output.notebook_output.result)
        if (
            report["group_id"] != group["id"]
            or report["processed_batches"] < 1
            or report["assertions_passed"] < 1
        ):
            raise RuntimeError("Invalid integration evidence")
        evidence.append(report)
    Path("integration-report.json").write_text(
        json.dumps(
            {
                "commit": os.environ["GITHUB_SHA"],
                "environment": "dev",
                "groups": evidence,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
