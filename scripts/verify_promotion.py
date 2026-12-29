"""Require a successful dev deployment artifact for this exact commit before prod."""

import io
import json
import os
import urllib.parse
import urllib.request
import zipfile


def approved_record(record, sha):
    return (
        record.get("commit") == sha
        and record.get("environment") == "dev"
        and record.get("integration_validated") is True
        and bool(record.get("groups"))
        and all(
            g.get("processed_batches", 0) > 0 and g.get("assertions_passed", 0) > 0
            for g in record["groups"]
        )
    )


def main():
    api = os.environ["GITHUB_API_URL"].rstrip("/")
    repo = os.environ["GITHUB_REPOSITORY"]
    sha = os.environ["GITHUB_SHA"]
    token = os.environ["GH_TOKEN"]

    def get(path):
        request = urllib.request.Request(
            f"{api}/repos/{repo}/{path}",
            headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
        )
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)

    query = urllib.parse.urlencode({"name": f"validated-dev-{sha}", "per_page": 100})
    artifacts = get(f"actions/artifacts?{query}")["artifacts"]
    for artifact in artifacts:
        if artifact["expired"]:
            continue
        run = artifact.get("workflow_run", {})
        if run.get("head_sha") != sha:
            continue
        result = get(f"actions/runs/{run['id']}")
        if (
            result["conclusion"] == "success"
            and result["path"].split("@")[0] == ".github/workflows/deploy.yml"
        ):
            # requests strips Authorization on redirects to a different host.
            import requests

            response = requests.get(
                f"{api}/repos/{repo}/actions/artifacts/{artifact['id']}/zip",
                headers={"Authorization": f"Bearer {token}"},
                timeout=30,
            )
            response.raise_for_status()
            with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
                info = archive.getinfo("deployment-record.json")
                if info.file_size > 1_000_000:
                    raise ValueError("Oversized deployment record")
                record = json.loads(archive.read(info))
            if approved_record(record, sha):
                print(f"Confirmed successful dev processing and assertions for commit {sha}")
                return
    raise SystemExit(
        "Production blocked: no successful dev deployment artifact for this exact commit"
    )


if __name__ == "__main__":
    main()
