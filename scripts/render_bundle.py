"""Render supported bundle YAML from authoritative environment/group configuration."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ingestion.config import load_project  # noqa: E402


def notebook(task_key, file, group="", depends=None):
    task = {
        "task_key": task_key,
        "notebook_task": {
            "notebook_path": f"../src/notebooks/{file}.py",
            "base_parameters": {
                "config_path": "${workspace.file_path}/generated/runtime.json",
                "group_id": group,
                "run_id": "{{job.run_id}}",
            },
        },
    }
    if depends:
        task["depends_on"] = depends
    return task


def render(config):
    env, uc, ops = config["environment"], config["unity_catalog"], config["operations"]
    jobs, pipelines = {}, {}
    notification = {"on_failure": ops["failure_emails"]} if ops["failure_emails"] else {}
    common = {
        "max_concurrent_runs": 1,
        "queue": {"enabled": True},
        "timeout_seconds": ops["timeout_seconds"],
        "performance_target": "STANDARD",
        "email_notifications": notification,
        "tags": {"aidevkit_project": "ai-dev-kit", "environment": env},
        "permissions": [
            {"group_name": config["permissions"]["operator_group"], "level": "CAN_MANAGE_RUN"}
        ],
    }
    notification = config.get("notifications", {})
    if notification.get("enabled"):
        if not notification.get("destination_id"):
            raise ValueError(
                "Deploy notification infrastructure/destination before rendering enabled webhook resources"
            )
        common["webhook_notifications"] = {
            "on_success": [{"id": notification["destination_id"]}],
            "on_failure": [{"id": notification["destination_id"]}],
        }
    for group in config["processing_groups"]:
        gid = group["id"]
        # Bundle keys must be unique across resource types, so jobs and pipelines cannot share one.
        pipeline_key = f"{gid}_pipeline"
        pipelines[pipeline_key] = {
            "name": group["pipeline_name"],
            "catalog": uc["catalog"],
            "schema": uc["bronze"],
            "serverless": True,
            "continuous": False,
            "development": env == "dev",
            "channel": "CURRENT",
            "root_path": "../src",
            "libraries": [{"glob": {"include": "../src/pipelines/**"}}],
            "configuration": {
                "project.config_path": "${workspace.file_path}/generated/runtime.json",
                "project.group_id": gid,
                "spark.sql.session.timeZone": "UTC",
            },
            "permissions": [
                {"group_name": config["permissions"]["operator_group"], "level": "CAN_VIEW"}
            ],
        }
        tasks = [
            notebook("prepare", "prepare", gid),
            {
                "task_key": "ready",
                "depends_on": [{"task_key": "prepare"}],
                "condition_task": {
                    "op": "EQUAL_TO",
                    "left": "{{tasks.prepare.values.ready}}",
                    "right": "true",
                },
            },
            {
                "task_key": "process",
                "depends_on": [{"task_key": "ready", "outcome": "true"}],
                "pipeline_task": {
                    "pipeline_id": "${resources.pipelines." + pipeline_key + ".id}",
                    "full_refresh": False,
                },
            },
            notebook("finalize", "finalize", gid, [{"task_key": "process"}]),
            notebook("validate", "validate", gid, [{"task_key": "finalize"}]),
            notebook("report_rejections", "report_rejections", gid, [{"task_key": "prepare"}]),
        ]
        for task in tasks:
            if "condition_task" not in task:
                task.update({"max_retries": ops["max_retries"], "min_retry_interval_millis": 60000})
        jobs[gid] = {
            **common,
            "name": group["job_name"],
            "trigger": {
                "pause_status": group["trigger"]["pause_status"],
                "file_arrival": {
                    key: value for key, value in group["trigger"].items() if key != "pause_status"
                },
            },
            "tasks": tasks,
        }
    jobs["deploy_views"] = {
        **common,
        "name": ops["views_job_name"],
        "tasks": [notebook("views", "views")],
    }
    jobs["health"] = {
        **common,
        "name": ops["health_job_name"],
        "tasks": [notebook("health", "health")],
        "schedule": {
            "quartz_cron_expression": ops["health_cron"],
            "timezone_id": config["timezone"],
            "pause_status": ops["health_pause_status"],
        },
    }
    target = {
        "workspace": {
            "host": config["workspace"]["host"],
            "root_path": config["workspace"]["root_path"],
        },
        "run_as": {"service_principal_name": config["auth"]["runtime_client_id"]},
        # Applied to the deployed folder, jobs and pipelines. CAN_RUN lets the runtime identity
        # read code and start its pipelines, but not edit code or resource definitions.
        "permissions": [
            {
                "service_principal_name": config["auth"]["deployment_client_id"],
                "level": "CAN_MANAGE",
            },
            {"service_principal_name": config["auth"]["runtime_client_id"], "level": "CAN_RUN"},
        ],
    }
    if env == "prod":
        # Dev deliberately has no mode: "development" would prefix the configured resource names,
        # which notifications and the permission audit look up. Pipelines set development above.
        target["mode"] = "production"
    return {"targets": {env: target}, "resources": {"jobs": jobs, "pipelines": pipelines}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", choices=["dev", "prod"], required=True)
    parser.add_argument(
        "--template", action="store_true", help="Structural checks only; output is not deployable"
    )
    args = parser.parse_args()
    config = load_project(ROOT, args.environment, strict=not args.template)
    if (
        args.template
        and config.get("notifications", {}).get("enabled")
        and not config["notifications"].get("destination_id")
    ):
        config["notifications"]["destination_id"] = "<NOTIFICATION_DESTINATION_ID>"
    output = ROOT / "generated"
    output.mkdir(exist_ok=True)
    (output / "resources.yml").write_text(yaml.safe_dump(render(config), sort_keys=False))
    (output / "runtime.json").write_text(json.dumps(config, indent=2) + "\n")
    print(f"Rendered {args.environment}; template={args.template}. No cloud resources changed.")


if __name__ == "__main__":
    main()
