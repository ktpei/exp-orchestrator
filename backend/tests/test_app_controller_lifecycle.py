"""App Controller lifecycle with a fake Corelink Admin API and a fake executor.

Covers token provisioning (S9), launch settings and CA mounting, status from
runtime reports, graceful stop + revocation, and rollback on failures.
"""

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app_controller  # noqa: E402
from corelink_admin import AdminConfig, AdminError  # noqa: E402
from executors.base import ContainerStatus  # noqa: E402
from executors.local import LocalDockerExecutor  # noqa: E402
from executors import ContainerSpec  # noqa: E402
from main import app  # noqa: E402

client = TestClient(app)

TEMPLATE = {
    "apiVersion": "corelink.plugins/v1alpha1",
    "kind": "AppTemplate",
    "name": "scale-demo",
    "version": "1.0.0",
    "inputs": {"sensor": {"schema": "corelink.example.numeric-reading/1", "encoding": "application/json"}},
    "plugins": {"scaler": {"plugin": "numeric-scale@1.0.0", "parameters": {"factor": 2}}},
    "connections": [{"from": "inputs.sensor", "to": "scaler.reading"}],
    "outputs": {"result": {"from": "scaler.scaled"}},
}
BINDINGS = {
    "apiVersion": "corelink.plugins/v1alpha1",
    "kind": "AppBindings",
    "server": "lab",
    "inputs": {"sensor": {"workspace": "robot-1-sensors", "streamId": 1234}},
}


class FakeAdmin:
    def __init__(self):
        self.calls = []
        self.fail_on = set()
        self.tokens = {}

    def _maybe_fail(self, op):
        if op in self.fail_on:
            raise AdminError(op, 500, "injected")

    async def create_workspace(self, name):
        self._maybe_fail("create_workspace")
        self.calls.append(("create_workspace", name))

    async def delete_workspace(self, name):
        self._maybe_fail("delete_workspace")
        self.calls.append(("delete_workspace", name))
        return True

    async def create_app_token(self, name, workspaces, description=""):
        self._maybe_fail("create_app_token")
        token = f"!secret-token-for-{name}"
        self.tokens[name] = token
        self.calls.append(("create_app_token", name, list(workspaces)))
        return token

    async def revoke_app_token(self, token):
        self._maybe_fail("revoke_app_token")
        self.calls.append(("revoke_app_token", token))
        return True


class FakeExecutor:
    def __init__(self):
        self.specs = []
        self.stops = []
        self.logs_by_id = {}
        self.state_by_id = {}
        self.start_fails = False
        self.remove_fails = False

    async def start(self, spec):
        if self.start_fails:
            return ContainerStatus(node_id=spec.node_id, container_id="", status="failed",
                                   error="image not found")
        cid = f"cid-{len(self.specs) + 1}"
        self.specs.append(spec)
        self.state_by_id[cid] = "running"
        return ContainerStatus(node_id=spec.node_id, container_id=cid, status="running")

    async def stop(self, container_id, grace_seconds=0, remove=True):
        self.stops.append((container_id, grace_seconds, remove))
        if not remove:
            self.state_by_id[container_id] = "exited"
            return True
        return not self.remove_fails

    async def status(self, container_id):
        return ContainerStatus(node_id="", container_id=container_id,
                               status=self.state_by_id.get(container_id, "unknown"))

    async def logs(self, container_id, tail=100):
        return "\n".join(json.dumps(r) if isinstance(r, dict) else r
                         for r in self.logs_by_id.get(container_id, []))

    async def health_check(self):
        return True


def report(state, seq, **fields):
    return {"state": state, "seq": seq, "instance_id": None, "node": "scaler",
            "generation": 1, **fields}


@pytest.fixture
def env(monkeypatch):
    admin = FakeAdmin()
    executor = FakeExecutor()
    monkeypatch.setattr(app_controller, "_get_admin_client", lambda: admin)
    monkeypatch.setattr(app_controller, "get_executor", lambda strategy=None: executor)
    monkeypatch.setenv("CORELINK_HOST", "host.docker.internal")
    monkeypatch.setenv("CORELINK_PORT", "20012")
    monkeypatch.setenv("CORELINK_CA_FILE", "/host/lab/ca.pem")
    yield SimpleNamespace(admin=admin, executor=executor)
    app_controller._app_instances.clear()
    app_controller._instance_secrets.clear()


def run():
    resp = client.post("/api/v1/apps/run",
                       json={"template": TEMPLATE, "bindings": BINDINGS, "executor": "docker"})
    assert resp.status_code == 200, resp.text
    return resp.json()


def ready_reports(instance_id, output_id=37):
    return [
        report("starting", 1, instance_id=instance_id, params={"factor": 2.0}),
        report("registered", 2, instance_id=instance_id,
               outputs={"scaled": {"workspace": "ws", "streamId": output_id}}),
        report("bound", 3, instance_id=instance_id, receiver_id=9,
               inputs={"reading": {"workspace": "robot-1-sensors", "streamId": 1234}}),
        report("ready", 4, instance_id=instance_id, inputs={"reading": 1234},
               outputs={"scaled": output_id}, receiver_id=9),
    ]


class TestRunProvisioning:
    def test_creates_workspace_and_scoped_token_then_launches(self, env):
        body = run()
        iid, ws = body["instance_id"], body["workspace"]
        assert body["status"] == "starting"
        assert env.admin.calls == [
            ("create_workspace", ws),
            ("create_app_token", f"{iid}-scaler-g1", ["robot-1-sensors", ws]),
        ]
        spec = env.executor.specs[0]
        assert spec.env_vars["CORELINK_APP_TOKEN"] == env.admin.tokens[f"{iid}-scaler-g1"]
        assert spec.env_vars["CORELINK_INSTANCE_ID"] == iid
        assert spec.env_vars["CORELINK_NODE_ID"] == "scaler"
        assert spec.env_vars["CORELINK_GENERATION"] == "1"
        assert spec.env_vars["CORELINK_INPUT_STREAM_ID"] == "1234"
        assert spec.env_vars["CORELINK_OUTPUT_WORKSPACE"] == ws
        assert spec.env_vars["CORELINK_HOST"] == "host.docker.internal"
        # Host CA path is mounted read-only and remapped inside the container.
        assert spec.volumes == {"/host/lab/ca.pem": app_controller.RUNTIME_CA_PATH}
        assert spec.env_vars["CORELINK_CA_FILE"] == app_controller.RUNTIME_CA_PATH
        assert not any(k.startswith("CORELINK_ADMIN") for k in spec.env_vars)

    def test_token_never_in_responses(self, env):
        body = run()
        token = next(iter(env.admin.tokens.values()))
        status = client.get(f"/api/v1/apps/{body['instance_id']}/status").json()
        listing = client.get("/api/v1/apps").json()
        for payload in (body, status, listing):
            assert token not in json.dumps(payload)
        assert status["plugins"]["scaler"]["env"]["CORELINK_APP_TOKEN"] == "<redacted>"

    def test_without_admin_config_still_blocked(self, env, monkeypatch):
        monkeypatch.setattr(app_controller, "_get_admin_client", lambda: None)
        body = run()
        assert body["status"] == "failed"
        assert env.executor.specs == []
        status = client.get(f"/api/v1/apps/{body['instance_id']}/status").json()
        assert status["plugins"]["scaler"]["missing_launch_settings"] == ["CORELINK_APP_TOKEN"]


class TestStatusFromReports:
    def test_ready_report_sets_ready_and_real_output_id(self, env):
        body = run()
        env.executor.logs_by_id["cid-1"] = ["Closing down Corelink..."] + ready_reports(body["instance_id"])
        status = client.get(f"/api/v1/apps/{body['instance_id']}/status").json()
        assert status["status"] == "ready"
        assert status["plugins"]["scaler"]["status"] == "ready"
        assert status["outputs"]["result"]["streamId"] == 37
        assert status["streams"]["scaler.scaled"]["streamId"] == 37

    def test_partial_reports_stay_starting(self, env):
        body = run()
        env.executor.logs_by_id["cid-1"] = ready_reports(body["instance_id"])[:2]
        status = client.get(f"/api/v1/apps/{body['instance_id']}/status").json()
        assert status["status"] == "starting"
        assert status["outputs"]["result"]["streamId"] == 37

    def test_reports_from_other_generation_or_instance_ignored(self, env):
        body = run()
        stale = [dict(r, generation=0) for r in ready_reports(body["instance_id"])]
        other = ready_reports("app-someoneelse")
        env.executor.logs_by_id["cid-1"] = stale + other
        status = client.get(f"/api/v1/apps/{body['instance_id']}/status").json()
        assert status["status"] == "starting"
        assert status["outputs"]["result"]["streamId"] is None

    def test_failed_report_fails_instance(self, env):
        body = run()
        env.executor.logs_by_id["cid-1"] = ready_reports(body["instance_id"]) + [
            report("failed", 5, instance_id=body["instance_id"],
                   reason="input processing failed", error_type="ValueError")]
        status = client.get(f"/api/v1/apps/{body['instance_id']}/status").json()
        assert status["status"] == "failed"
        assert status["plugins"]["scaler"]["runtime"]["reason"] == "input processing failed"

    def test_container_exit_without_stopped_report_fails(self, env):
        body = run()
        env.executor.logs_by_id["cid-1"] = ready_reports(body["instance_id"])
        env.executor.state_by_id["cid-1"] = "exited"
        status = client.get(f"/api/v1/apps/{body['instance_id']}/status").json()
        assert status["status"] == "failed"

    def test_logs_endpoint_returns_only_real_lines(self, env):
        body = run()
        assert client.get(f"/api/v1/apps/{body['instance_id']}/logs").json()["logs"] == []


class TestStop:
    def test_graceful_stop_then_revoke_then_delete_workspace(self, env):
        body = run()
        iid = body["instance_id"]
        env.executor.logs_by_id["cid-1"] = ready_reports(iid) + [
            report("stopping", 5, instance_id=iid, counters={"accepted": 6, "emitted": 6}),
            report("stopped", 6, instance_id=iid, discarded=0,
                   counters={"accepted": 6, "emitted": 6}),
        ]
        result = client.post(f"/api/v1/apps/{iid}/stop").json()
        assert result["status"] == "stopped"
        assert result["cleanup_errors"] == []
        assert env.executor.stops == [("cid-1", app_controller.STOP_GRACE_SECONDS, False),
                                      ("cid-1", 0, True)]
        token = env.admin.tokens[f"{iid}-scaler-g1"]
        assert env.admin.calls[-2:] == [("revoke_app_token", token),
                                        ("delete_workspace", body["workspace"])]
        status = client.get(f"/api/v1/apps/{iid}/status").json()
        assert status["plugins"]["scaler"]["runtime"]["discarded"] == 0
        assert status["plugins"]["scaler"]["messages_out"] == 6
        assert iid not in app_controller._instance_secrets

        again = client.post(f"/api/v1/apps/{iid}/stop").json()
        assert again["status"] == "stopped"
        assert len(env.admin.calls) == 4  # nothing released twice

    def test_delete_keeps_record_when_cleanup_fails_then_retries(self, env):
        body = run()
        iid = body["instance_id"]
        env.admin.fail_on.add("revoke_app_token")
        resp = client.delete(f"/api/v1/apps/{iid}")
        assert resp.status_code == 409
        assert iid in app_controller._app_instances
        assert app_controller._app_instances[iid]["status"] == "cleanup_failed"

        env.admin.fail_on.clear()
        assert client.delete(f"/api/v1/apps/{iid}").status_code == 200
        assert iid not in app_controller._app_instances
        assert ("delete_workspace", body["workspace"]) in env.admin.calls


class TestRollback:
    def test_token_failure_deletes_workspace_and_launches_nothing(self, env):
        env.admin.fail_on.add("create_app_token")
        body = run()
        assert body["status"] == "failed"
        assert env.executor.specs == []
        assert ("delete_workspace", body["workspace"]) in env.admin.calls
        assert body["cleanup_errors"] == []

    def test_launch_failure_revokes_token_and_deletes_workspace(self, env):
        env.executor.start_fails = True
        body = run()
        assert body["status"] == "failed"
        assert "image not found" in body["message"]
        token = next(iter(env.admin.tokens.values()))
        assert ("revoke_app_token", token) in env.admin.calls
        assert ("delete_workspace", body["workspace"]) in env.admin.calls
        assert token not in json.dumps(body)


class TestAdminConfig:
    def test_requires_url_secret_and_owner(self):
        assert AdminConfig.from_env({"CORELINK_ADMIN_URL": "https://x"}) is None
        config = AdminConfig.from_env({"CORELINK_ADMIN_URL": "https://x/",
                                       "CORELINK_ADMIN_SECRET": "s3cret-value",
                                       "CORELINK_ADMIN_OWNER": "orchestrator",
                                       "CORELINK_CA_FILE": "/ca.pem"})
        assert (config.url, config.owner, config.ca_file) == ("https://x", "orchestrator", "/ca.pem")
        assert "s3cret-value" not in repr(config)


class TestLocalExecutorSecrets:
    @pytest.mark.asyncio
    async def test_env_passed_by_name_and_volumes_read_only(self, monkeypatch):
        captured = {}

        def fake_run(cmd, **kwargs):
            captured["cmd"], captured["env"] = cmd, kwargs.get("env")
            return SimpleNamespace(returncode=0, stdout="cid\n", stderr="")

        monkeypatch.setattr(subprocess, "run", fake_run)
        await LocalDockerExecutor().start(ContainerSpec(
            node_id="n1", image="img", env_vars={"CORELINK_APP_TOKEN": "!tok"},
            volumes={"/host/ca.pem": "/run/corelink/ca.pem"}))
        assert "!tok" not in " ".join(captured["cmd"])
        assert ["-e", "CORELINK_APP_TOKEN"] == captured["cmd"][captured["cmd"].index("-e"):][:2]
        assert captured["env"]["CORELINK_APP_TOKEN"] == "!tok"
        assert "/host/ca.pem:/run/corelink/ca.pem:ro" in captured["cmd"]

    @pytest.mark.asyncio
    async def test_graceful_stop_keeps_container_until_removed(self, monkeypatch):
        commands = []
        monkeypatch.setattr(subprocess, "run",
                            lambda cmd, **kw: commands.append(cmd) or SimpleNamespace(returncode=0))
        executor = LocalDockerExecutor()
        assert await executor.stop("cid", grace_seconds=10, remove=False)
        assert commands == [["docker", "stop", "--time", "10", "cid"]]
        assert await executor.stop("cid")
        assert commands[-1] == ["docker", "rm", "-f", "cid"]
