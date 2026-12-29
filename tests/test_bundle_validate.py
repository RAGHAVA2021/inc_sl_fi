"""Run the real `databricks bundle validate --strict` against a mock workspace on localhost.

The offline JSON schema cannot detect duplicate resource keys, mode restrictions or unsafe folders.
This does not check authentication, real permissions or whether a deployment succeeds.
"""

import importlib.util
import json
import os
import shutil
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
DEPLOY = "11111111-1111-1111-1111-111111111111"
RUNTIME = "22222222-2222-2222-2222-222222222222"
HOME = f"/Workspace/Users/{DEPLOY}"

pytestmark = pytest.mark.skipif(not shutil.which("databricks"), reason="Databricks CLI required")


class Workspace(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlparse(self.path)
        status, body = 200, {}
        if url.path.endswith("/scim/v2/Me"):
            body = {"id": "1", "userName": DEPLOY, "displayName": "deploy", "active": True}
        elif url.path.endswith("/workspace/get-status"):
            path = parse_qs(url.query)["path"][0]
            if path in self.server.folders:
                body = {"object_type": "DIRECTORY", "object_id": 1, "path": path}
            else:
                status = 404
                body = {
                    "error_code": "RESOURCE_DOES_NOT_EXIST",
                    "message": f"Path ({path}) doesn't exist.",
                }
        elif "/permissions/directories/" in url.path:
            body = {
                "object_id": "/directories/1",
                "access_control_list": [
                    {
                        "service_principal_name": DEPLOY,
                        "all_permissions": [{"permission_level": "CAN_MANAGE"}],
                    }
                ],
            }
        self.reply(status, body)

    def do_POST(self):  # The CLI creates the deployment folder and a sync probe.
        content = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if self.path.endswith("/workspace/mkdirs"):
            self.server.folders.add(json.loads(content)["path"])
        self.reply(200, {})

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


@pytest.fixture
def host():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Workspace)
    server.folders = {"/Workspace", "/Workspace/Users", HOME}
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize("environment", ["dev", "prod"])
def test_bundle_passes_strict_cli_validation(config, host, environment, tmp_path):
    spec = importlib.util.spec_from_file_location("render", ROOT / "scripts/render_bundle.py")
    renderer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(renderer)
    config["environment"] = environment
    config["workspace"] = {"host": host, "root_path": f"{HOME}/file_ingestion/{environment}"}
    config["auth"].update(deployment_client_id=DEPLOY, runtime_client_id=RUNTIME)
    checkout = tmp_path / "checkout"
    for name in ["src", "sql", "tests", ".github"]:
        shutil.copytree(ROOT / name, checkout / name, ignore=shutil.ignore_patterns("__pycache__"))
    for name in ["databricks.yml", ".gitignore"]:
        shutil.copy(ROOT / name, checkout / name)
    (checkout / "generated").mkdir()
    (checkout / "generated/resources.yml").write_text(yaml.safe_dump(renderer.render(config)))
    (checkout / "generated/runtime.json").write_text(json.dumps(config))
    result = subprocess.run(
        ["databricks", "bundle", "validate", "--strict", "-t", environment, "-o", "json"],
        cwd=checkout,
        env={
            "PATH": os.environ["PATH"],
            "HOME": str(tmp_path),
            "DATABRICKS_HOST": host,
            "DATABRICKS_TOKEN": "mock-token",
        },
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    resources = json.loads(result.stdout)["resources"]
    runtime = {"level": "CAN_RUN", "service_principal_name": RUNTIME}
    for group in config["processing_groups"]:
        job = resources["jobs"][group["id"]]
        pipeline = resources["pipelines"][group["id"] + "_pipeline"]
        assert job["name"] == group["job_name"] and pipeline["name"] == group["pipeline_name"]
        assert job["trigger"]["pause_status"] == group["trigger"]["pause_status"]
        assert pipeline["development"] is (environment == "dev")
        for resource in (job, pipeline):
            assert resource["run_as"] == {"service_principal_name": RUNTIME}
        assert runtime in pipeline["permissions"]
        assert {"level": "CAN_VIEW", "group_name": "operators"} in pipeline["permissions"]
        assert {"level": "CAN_MANAGE_RUN", "group_name": "operators"} in job["permissions"]
        for resource in (job, pipeline):
            levels = {
                p["level"]
                for p in resource["permissions"]
                if p.get("service_principal_name") == RUNTIME
            }
            assert levels <= {"CAN_RUN", "CAN_MANAGE_RUN"}
