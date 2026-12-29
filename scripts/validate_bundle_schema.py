"""Offline structure/type check against the installed Databricks CLI bundle schema."""

import json
import subprocess
from pathlib import Path

import jsonschema
import yaml


def normalize_patterns(node):
    # CLI uses Go Unicode property syntax. All project resource identifiers are ASCII;
    # translate the equivalent ASCII subset for Python's regex engine.
    if isinstance(node, dict):
        if "pattern" in node:
            node["pattern"] = (
                node["pattern"]
                .replace(r"[\p{L}\p{N}]", "[A-Za-z0-9]")
                .replace(r"\p{L}", "[A-Za-z]")
            )
        for value in node.values():
            normalize_patterns(value)
    elif isinstance(node, list):
        for value in node:
            normalize_patterns(value)


def main():
    schema = json.loads(subprocess.check_output(["databricks", "bundle", "schema"], text=True))
    normalize_patterns(schema)
    value = yaml.safe_load(Path("generated/resources.yml").read_text())
    jsonschema.Draft7Validator(schema).validate(value)
    print(
        "Generated bundle structure matches the installed CLI schema; workspace validation not performed."
    )


if __name__ == "__main__":
    main()
