"""Load two authoritative environment configs plus shared source contracts."""

from __future__ import annotations

import json
import re
import warnings
from pathlib import Path


class ConfigError(ValueError):
    pass


def identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", value):
        raise ConfigError(f"Unsafe identifier: {value!r}")
    return value


def sql_name(value: str) -> str:
    return ".".join(f"`{identifier(part)}`" for part in value.split("."))


def placeholder_paths(value, prefix=""):
    if isinstance(value, dict):
        for key, child in value.items():
            yield from placeholder_paths(child, f"{prefix}.{key}".strip("."))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from placeholder_paths(child, f"{prefix}[{index}]")
    elif isinstance(value, str) and re.search(r"<[A-Z][A-Za-z0-9_]*>", value):
        yield prefix


def load_project(root: Path, environment: str, *, strict=True) -> dict:
    import yaml  # Local/CI rendering only; runtime JSON loading has no PyYAML dependency.

    if environment not in {"dev", "prod"}:
        raise ConfigError("Environment must be dev or prod")
    config = yaml.safe_load((root / f"config/{environment}.yml").read_text())
    config["sources"] = yaml.safe_load((root / "config/sources.yml").read_text())["sources"]
    notification_path = root / "config/notifications.yml"
    if notification_path.exists():
        notification = yaml.safe_load(notification_path.read_text())
        destination_path = root / "generated/notification-destinations.json"
        destination_ids = (
            json.loads(destination_path.read_text()) if destination_path.exists() else {}
        )
        config["notifications"] = {
            "enabled": notification["enabled"],
            "destination_id": destination_ids.get(environment),
        }
    validate(config, strict=strict)
    if strict:
        other = "prod" if environment == "dev" else "dev"
        other_auth = yaml.safe_load((root / f"config/{other}.yml").read_text())["auth"]
        check_identity_isolation(environment, config["auth"], other, other_auth)
    return config


def check_identity_isolation(environment, auth, other, other_auth):
    """Runtime identities are never reused across environments; deployment may be, knowingly."""

    def client(values, role):
        value = values[f"{role}_client_id"]
        return None if list(placeholder_paths(value)) else value.strip().lower()

    for role, other_role in [
        ("runtime", "runtime"),
        ("runtime", "deployment"),
        ("deployment", "runtime"),
    ]:
        if client(auth, role) == client(other_auth, other_role):
            raise ConfigError(
                f"{environment} {role}_client_id is also the {other} {other_role}_client_id; "
                "use a separate runtime service principal per environment"
            )
    if client(auth, "deployment") == client(other_auth, "deployment"):
        warnings.warn(
            "dev and prod share one deployment service principal, so a dev deployment runs with "
            "an identity that can change prod; prefer a separate prod deployment identity",
            stacklevel=3,
        )


def validate(config: dict, *, strict=True):
    if config["environment"] not in {"dev", "prod"}:
        raise ConfigError("Unknown environment")
    if config["timezone"] != "Australia/Sydney":
        raise ConfigError("Local timezone must be Australia/Sydney")
    if config["auth"]["mode"] not in {"github-oidc", "azure-cli"}:
        raise ConfigError("Choose github-oidc or azure-cli authentication")
    if strict:
        missing = list(placeholder_paths(config))
        if missing:
            raise ConfigError("Unresolved required values: " + ", ".join(missing))
        if not config["delivery"]["contract_confirmed"]:
            raise ConfigError(
                "Confirm immutable completed files and the cross-source batch contract"
            )
        if not config["operations"]["failure_emails"]:
            raise ConfigError("Configure failure notification recipients")
        deployment = config["auth"]["deployment_client_id"].strip().lower()
        if deployment == config["auth"]["runtime_client_id"].strip().lower():
            raise ConfigError("Deployment and runtime must be different service principals")
        # /Workspace/Shared is writable by every workspace user, including the runtime identity.
        root_path = config["workspace"]["root_path"].lower()
        if not root_path.startswith(f"/workspace/users/{deployment}/"):
            raise ConfigError(
                "workspace.root_path must be under /Workspace/Users/<deployment_client_id>/"
            )
        if config["operations"]["health_pause_status"] != "UNPAUSED":
            raise ConfigError("Enable operational health monitoring before deployment")
    sources = config["sources"]
    owners, names, group_ids = {}, set(), set()
    for group in config["processing_groups"]:
        gid = identifier(group["id"])
        if gid in group_ids:
            raise ConfigError(f"Duplicate group identifier: {gid}")
        group_ids.add(gid)
        if gid in {"deploy_views", "health"}:
            raise ConfigError(f"Reserved group identifier: {gid}")
        for value in [group["job_name"], group["pipeline_name"]]:
            if value in names:
                raise ConfigError(f"Repeated resource name: {value}")
            names.add(value)
        if group["readiness_policy"] != "all_members_ready":
            raise ConfigError(f"{gid}: only all_members_ready is implemented")
        if not group["sources"] or len(set(group["sources"])) != len(group["sources"]):
            raise ConfigError(f"{gid}: members must be nonempty and unique")
        for setting in ["min_time_between_triggers_seconds", "wait_after_last_change_seconds"]:
            if group["trigger"][setting] < 60:
                raise ConfigError(f"{gid}: {setting} must be >= 60")
        if (
            group["trigger"]["wait_after_last_change_seconds"]
            < config["delivery"]["settle_seconds"]
        ):
            raise ConfigError(f"{gid}: trigger wait must cover settle_seconds")
        if group["trigger"]["pause_status"] not in {"PAUSED", "UNPAUSED"}:
            raise ConfigError(f"{gid}: invalid trigger pause status")
        for sid in group["sources"]:
            identifier(sid)
            if sid not in sources or sid not in config["source_paths"]:
                raise ConfigError(f"{gid}: unknown source/path {sid}")
            if sid in owners:
                raise ConfigError(f"{sid}: already owned by {owners[sid]}")
            owners[sid] = gid
            source = sources[sid]
            if source["delivery_mode"] not in {"filename", "manifest"}:
                raise ConfigError(f"{sid}: unsupported delivery mode")
            if strict and source["delivery_mode"] == "filename":
                pattern = re.compile(source["filename_regex"])
                if pattern.groups < source["batch_id_group"] or source["batch_id_group"] < 1:
                    raise ConfigError(f"{sid}: filename regex must capture the shared batch ID")
            if strict and source["freshness_seconds"] <= 0:
                raise ConfigError(f"{sid}: supply a positive freshness SLA")
            if source["mode"] not in {"incremental", "append", "snapshot"}:
                raise ConfigError(f"{sid}: invalid mode")
            if source["mode"] == "incremental" and (
                not source["keys"] or not source["sequence_by"]
            ):
                raise ConfigError(f"{sid}: keys and sequence_by are mandatory")
            if source["mode"] == "snapshot" and source["empty_snapshot_policy"] != "reject":
                raise ConfigError("Empty snapshot support must be implemented before enabling it")
            if strict and not source["transformations_reviewed"]:
                raise ConfigError(f"{sid}: business transformations have not been reviewed")
            if source["mode"] == "append" and source.get("event_keys"):
                raise ConfigError(
                    "Cross-file append deduplication is not enabled; specify its retention contract first"
                )
            if "_ingest_" in source["schema_ddl"] or "_rescued_data" in source["schema_ddl"]:
                raise ConfigError(f"{sid}: source schema uses reserved ingestion metadata names")
            if strict:
                for column in source["keys"] + source["sequence_by"]:
                    identifier(column)
            landing = config["source_paths"][sid].rstrip("/")
            trigger = group["trigger"]["url"].rstrip("/")
            if landing != trigger and not landing.startswith(trigger + "/"):
                raise ConfigError(
                    f"{sid}: landing directory must be below the group's trigger path"
                )
        if len(group["sources"]) > 1 and not group["gold_enabled"]:
            raise ConfigError(f"{gid}: combined groups must declare gold_enabled")
        if strict and not group["validation_assertions"]:
            raise ConfigError(f"{gid}: supply integration SQL assertions")
        if group["gold_enabled"]:
            gold = group["gold"]
            if strict:
                identifier(gold["table"])
            if gold["base_source"] not in group["sources"]:
                raise ConfigError(f"{gid}: gold base is not a group member")
            seen = {gold["base_source"]}
            for join in gold["joins"]:
                if join["source"] not in group["sources"] or join["source"] in seen:
                    raise ConfigError(f"{gid}: invalid/repeated gold join source")
                if join["how"] not in {"inner", "left", "right", "full"}:
                    raise ConfigError("Unsupported gold join type")
                if join["relationship"] not in {"one_to_one", "many_to_one"}:
                    raise ConfigError(
                        "Implement an explicit multiplication policy for this join relationship"
                    )
                if not join["right_unique_keys"] or (
                    join["relationship"] == "one_to_one" and not join["left_unique_keys"]
                ):
                    raise ConfigError("Configure the unique join keys for cardinality checks")
                seen.add(join["source"])
            if seen != set(group["sources"]):
                raise ConfigError(f"{gid}: every group member must participate in gold")
    if set(owners) != set(sources):
        raise ConfigError("Every source must belong to exactly one group")
    if strict:
        for key in ["catalog", "bronze", "silver", "gold", "control", "views", "staging_volume"]:
            identifier(config["unity_catalog"][key])


def runtime_config(path: str) -> dict:
    config = json.loads(Path(path).read_text())
    validate(config)
    return config
