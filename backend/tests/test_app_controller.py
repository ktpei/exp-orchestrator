"""Comprehensive tests for App Controller, SQLite persistence, live controls,
multi-session container sharing, auth, and CLI commands.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Dict, List
from unittest.mock import patch

import pytest
from click.testing import CliRunner
from fastapi.testclient import TestClient

BACKEND_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BACKEND_DIR.parent
sys.path.insert(0, str(BACKEND_DIR))
sys.path.insert(0, str(REPO_ROOT))

import app_controller
from corelink_cli.cli import cli as corelink_cli
from executors.base import ContainerSpec, ContainerStatus, Executor
from main import app as fastapi_app


class _FakeExecutor(Executor):
    """Deterministic in-process container executor for controller tests."""

    def __init__(self):
        self.started: List[ContainerSpec] = []
        self.stopped: List[str] = []
        self.fail_on_image: str | None = None
        self.fail_stop: bool = False
        self.container_states: Dict[str, str] = {}
        self.container_logs: Dict[str, str] = {}
        self._counter = 0

    async def start(self, spec: ContainerSpec) -> ContainerStatus:
        self.started.append(spec)
        if self.fail_on_image and spec.image == self.fail_on_image:
            return ContainerStatus(
                node_id=spec.node_id,
                container_id="",
                status="failed",
                error=f"simulated launch error for {spec.image}",
            )
        self._counter += 1
        cid = f"fake-ctr-{self._counter}"
        self.container_states[cid] = "running"
        self.container_logs[cid] = f"booted {spec.image}\nready\n"
        return ContainerStatus(
            node_id=spec.node_id,
            container_id=cid,
            status="running",
            host="localhost",
        )

    async def stop(self, container_id: str) -> bool:
        if self.fail_stop:
            return False
        self.stopped.append(container_id)
        self.container_states[container_id] = "stopped"
        return True

    async def status(self, container_id: str) -> ContainerStatus:
        return ContainerStatus(
            node_id="",
            container_id=container_id,
            status=self.container_states.get(container_id, "unknown"),
            host="localhost",
        )

    async def logs(self, container_id: str, tail: int = 100) -> str:
        return self.container_logs.get(container_id, "")

    async def health_check(self) -> bool:
        return True


def _sample_manifest(name: str = "scale-shared", version: str = "1.0.0", max_sessions: int = 1) -> dict:
    return {
        "apiVersion": "corelink.plugins/v1alpha1",
        "kind": "Plugin",
        "name": name,
        "version": version,
        "image": f"registry.example.org/corelink/{name}:{version}",
        "inputs": {
            "reading": {
                "schema": "corelink.example.numeric-reading/1",
                "encoding": "application/json",
                "required": True,
            }
        },
        "outputs": {
            "scaled": {
                "schema": "corelink.example.numeric-reading/1",
                "encoding": "application/json",
            }
        },
        "parameters": {"factor": 2},
        "resources": {"cpu": 0.5, "memoryMiB": 128, "gpuCount": 0},
        "processing": {
            "queueMessages": 16,
            "queueBytes": 1048576,
            "overflow": "fail",
            "state": "stateless",
            "maxSessions": max_sessions,
        },
    }


def _sample_template(plugin_key: str = "numeric-scale@1.0.0", shared: bool = False, factor: int = 3) -> dict:
    return {
        "apiVersion": "corelink.plugins/v1alpha1",
        "kind": "AppTemplate",
        "name": "scale-demo",
        "version": "1.0.0",
        "inputs": {
            "sensor": {
                "schema": "corelink.example.numeric-reading/1",
                "encoding": "application/json",
                "required": True,
            }
        },
        "plugins": {
            "scaler": {
                "plugin": plugin_key,
                "parameters": {"factor": factor},
                "shared": shared,
            }
        },
        "connections": [{"from": "inputs.sensor", "to": "scaler.reading"}],
        "outputs": {"result": {"from": "scaler.scaled"}},
    }


@pytest.fixture
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = str(tmp_path / "controller.db")
    monkeypatch.setenv("CORELINK_APP_DB_PATH", db_file)
    monkeypatch.delenv("CORELINK_CONTROLLER_TOKEN", raising=False)
    monkeypatch.delenv("NATS_URL", raising=False)
    monkeypatch.delenv("NATS_HOST", raising=False)

    app_controller.init_store(db_file)
    fake_exec = _FakeExecutor()
    monkeypatch.setattr(app_controller, "get_executor", lambda _name=None: fake_exec)
    client = TestClient(fastapi_app)
    yield client, fake_exec, db_file


class TestPluginCatalogAndPersistence:
    def test_builtin_plugins_seeded_and_persisted(self, isolated_env) -> None:
        client, _, db_file = isolated_env
        resp = client.get("/api/v1/plugins")
        assert resp.status_code == 200
        keys = {p["key"] for p in resp.json()}
        assert {"numeric-scale@1.0.0", "caesar-cipher@1.0.0"} <= keys

        # Register a new plugin, verify conflict on mutation, and reload SQLite store
        manifest = _sample_manifest("custom-op", "1.0.0", max_sessions=4)
        reg = client.post("/api/v1/plugins/register", json=manifest)
        assert reg.status_code == 200

        mutated = {**manifest, "image": "registry.example.org/corelink/other:1.0.0"}
        conflict = client.post("/api/v1/plugins/register", json=mutated)
        assert conflict.status_code == 409

        # Re-open DB from disk to confirm persistence
        app_controller.init_store(db_file)
        listed = client.get("/api/v1/plugins").json()
        assert any(p["key"] == "custom-op@1.0.0" for p in listed)


class TestPlanningValidation:
    def test_rejects_cycles_and_missing_required_ports(self, isolated_env) -> None:
        client, _, _ = isolated_env
        m = _sample_manifest("loop-op", "1.0.0")
        assert client.post("/api/v1/plugins/register", json=m).status_code == 200

        cyclic_tmpl = {
            "apiVersion": "corelink.plugins/v1alpha1",
            "kind": "AppTemplate",
            "name": "cycle-app",
            "version": "1.0.0",
            "inputs": {},
            "plugins": {
                "a": {"plugin": "loop-op@1.0.0"},
                "b": {"plugin": "loop-op@1.0.0"},
            },
            "connections": [
                {"from": "a.scaled", "to": "b.reading"},
                {"from": "b.scaled", "to": "a.reading"},
            ],
            "outputs": {},
        }
        plan = client.post("/api/v1/apps/plan", json={"template": cyclic_tmpl}).json()
        assert plan["status"] == "failed_validation"
        assert any("Cycle detected" in err for err in plan["errors"])

    def test_rejects_missing_required_binding(self, isolated_env) -> None:
        client, _, _ = isolated_env
        tmpl = _sample_template()
        bindings = {
            "apiVersion": "corelink.plugins/v1alpha1",
            "kind": "AppBindings",
            "server": "local",
            "inputs": {},
        }
        plan = client.post("/api/v1/apps/plan", json={"template": tmpl, "bindings": bindings}).json()
        assert plan["status"] == "failed_validation"
        assert any("missing in bindings" in err for err in plan["errors"])


class TestLifecycleReliabilityAndWiring:
    def test_unsupported_executor_fails_strictly(self, isolated_env) -> None:
        client, _, _ = isolated_env
        resp = client.post(
            "/api/v1/apps/run",
            json={"template": _sample_template(), "executor": "unknown-backend"},
        )
        assert resp.status_code == 400
        assert "not supported" in resp.json()["detail"]

    def test_launch_failure_rolls_back_started_containers(self, isolated_env) -> None:
        client, fake_exec, _ = isolated_env
        bad_manifest = _sample_manifest("bad-op", "1.0.0")
        assert client.post("/api/v1/plugins/register", json=bad_manifest).status_code == 200
        fake_exec.fail_on_image = bad_manifest["image"]

        two_stage = {
            "apiVersion": "corelink.plugins/v1alpha1",
            "kind": "AppTemplate",
            "name": "two-stage",
            "version": "1.0.0",
            "inputs": {
                "sensor": {"schema": "corelink.example.numeric-reading/1", "encoding": "application/json", "required": True}
            },
            "plugins": {
                "first": {"plugin": "numeric-scale@1.0.0"},
                "second": {"plugin": "bad-op@1.0.0"},
            },
            "connections": [
                {"from": "inputs.sensor", "to": "first.reading"},
                {"from": "first.scaled", "to": "second.reading"},
            ],
            "outputs": {},
        }
        resp = client.post("/api/v1/apps/run", json={"template": two_stage, "executor": "docker"})
        assert resp.status_code == 502
        # First container must have been rolled back
        assert fake_exec.stopped == ["fake-ctr-1"]

    def test_env_wiring_live_status_real_logs_and_cleanup(self, isolated_env) -> None:
        client, fake_exec, db_file = isolated_env
        resp = client.post(
            "/api/v1/apps/run",
            json={"template": _sample_template(factor=4), "executor": "docker"},
        )
        assert resp.status_code == 200
        data = resp.json()
        inst_id = data["instance_id"]

        # Verify PARAM_FACTOR and control subject env vars
        spec = fake_exec.started[0]
        assert spec.env_vars["PARAM_FACTOR"] == "4"
        assert spec.env_vars["FACTOR"] == "4"
        assert spec.env_vars["IS_ACTIVE"] == "true"
        assert spec.env_vars["CONTROL_SUBJECT"] == f"app.{inst_id}.scaler.control"
        assert spec.env_vars["IN_READING_STREAM_ID"]
        assert spec.env_vars["OUT_SCALED_STREAM_ID"]

        # Real logs (no fabricated Corelink status lines)
        logs_resp = client.get(f"/api/v1/apps/{inst_id}/logs")
        assert logs_resp.status_code == 200
        assert logs_resp.json()["simulated"] is False
        assert logs_resp.json()["logs"] == ["booted registry.example.org/corelink/numeric-scale:1.0.0", "ready"]

        # Simulate container exit -> live status reports degraded
        fake_exec.container_states["fake-ctr-1"] = "exited"
        st = client.get(f"/api/v1/apps/{inst_id}/status").json()
        assert st["status"] == "degraded"
        assert st["plugins"]["scaler"]["status"] == "exited"

        # Persistence check after store reload
        app_controller.init_store(db_file)
        assert client.get(f"/api/v1/apps/{inst_id}/status").status_code == 200

        # Failed cleanup raises 500 instead of pretending stopped
        fake_exec.fail_stop = True
        bad_stop = client.post(f"/api/v1/apps/{inst_id}/stop")
        assert bad_stop.status_code == 500

        fake_exec.fail_stop = False
        good_stop = client.post(f"/api/v1/apps/{inst_id}/stop")
        assert good_stop.status_code == 200
        assert good_stop.json()["status"] == "stopped"

        deleted = client.delete(f"/api/v1/apps/{inst_id}")
        assert deleted.status_code == 200


class TestLiveParametersBypassAndSharing:
    def test_live_params_announce_toggle_and_events(self, isolated_env) -> None:
        client, _, _ = isolated_env
        inst_id = client.post(
            "/api/v1/apps/run",
            json={"template": _sample_template(factor=2), "executor": "docker"},
        ).json()["instance_id"]

        upd = client.post(
            f"/api/v1/apps/{inst_id}/plugins/scaler/parameters",
            json={"parameters": {"factor": 7}},
        )
        assert upd.status_code == 200
        assert upd.json()["parameters"]["factor"] == 7

        ann = client.post(
            f"/api/v1/apps/{inst_id}/plugins/scaler/announce",
            json={"parameters": {"gain_db": 0.0}, "schema_info": {"gain_db": {"type": "float"}}},
        )
        assert ann.status_code == 200
        assert "gain_db" in ann.json()["announced_parameters"]

        tog = client.post(
            f"/api/v1/apps/{inst_id}/plugins/scaler/toggle",
            json={"is_active": False},
        )
        assert tog.status_code == 200
        assert tog.json()["state"] == "bypassed"

        events = client.get(f"/api/v1/apps/{inst_id}/events").json()["events"]
        event_types = [e["event_type"] for e in events]
        assert "container_started" in event_types
        assert "app_ready" in event_types
        assert "parameter_updated" in event_types
        assert "parameter_announced" in event_types
        assert "plugin_toggled" in event_types

    def test_multi_session_shared_container_reuse_and_capacity_spillover(self, isolated_env) -> None:
        client, fake_exec, _ = isolated_env
        shared_manifest = _sample_manifest("shared-gain", "1.0.0", max_sessions=2)
        assert client.post("/api/v1/plugins/register", json=shared_manifest).status_code == 200

        tmpl = _sample_template(plugin_key="shared-gain@1.0.0", shared=True, factor=2)
        r1 = client.post("/api/v1/apps/run", json={"template": tmpl, "executor": "docker", "sharing_mode": "shared", "session_id": "user-1"}).json()
        r2 = client.post("/api/v1/apps/run", json={"template": tmpl, "executor": "docker", "sharing_mode": "shared", "session_id": "user-2"}).json()
        r3 = client.post("/api/v1/apps/run", json={"template": tmpl, "executor": "docker", "sharing_mode": "shared", "session_id": "user-3"}).json()

        # user-1 and user-2 share container 1 (capacity=2); user-3 spills over to container 2
        assert r1["containers"] == ["fake-ctr-1"]
        assert r2["containers"] == ["fake-ctr-1"]
        assert r3["containers"] == ["fake-ctr-2"]
        assert len(fake_exec.started) == 2

        pool = {c["container_id"]: c for c in client.get("/api/v1/containers").json()}
        assert pool["fake-ctr-1"]["active_sessions"] == 2
        assert pool["fake-ctr-2"]["active_sessions"] == 1

        # Stopping user-1 decrements refcount but keeps fake-ctr-1 running for user-2
        assert client.post(f"/api/v1/apps/{r1['instance_id']}/stop").status_code == 200
        assert "fake-ctr-1" not in fake_exec.stopped

        # Stopping user-2 drops refcount to 0 and stops fake-ctr-1
        assert client.post(f"/api/v1/apps/{r2['instance_id']}/stop").status_code == 200
        assert "fake-ctr-1" in fake_exec.stopped


class TestAuthAndCLI:
    def test_token_auth_enforcement(self, isolated_env, monkeypatch: pytest.MonkeyPatch) -> None:
        client, _, _ = isolated_env
        monkeypatch.setenv("CORELINK_CONTROLLER_TOKEN", "secret-123")

        denied = client.post("/api/v1/plugins/register", json=_sample_manifest("auth-op", "1.0.0"))
        assert denied.status_code == 401

        allowed = client.post(
            "/api/v1/plugins/register",
            json=_sample_manifest("auth-op", "1.0.0"),
            headers={"Authorization": "Bearer secret-123"},
        )
        assert allowed.status_code == 200

    def test_cli_init_and_json_lifecycle(self, isolated_env, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        client, _, _ = isolated_env
        runner = CliRunner()

        # Test scaffolded plugin init in temp dir
        monkeypatch.chdir(tmp_path)
        res = runner.invoke(corelink_cli, ["--json", "plugin", "init", "my-filter"])
        assert res.exit_code == 0, res.output
        payload = json.loads(res.output)
        assert "main.py" in payload["files"]
        assert "CONTROL_SUBJECT" in (tmp_path / "my-filter" / "main.py").read_text()

        # Wire CLI _req_ctx to route via FastAPI TestClient
        def _fake_http(endpoint, method="GET", data=None, controller_url="", token=""):
            r = client.request(method, endpoint, json=data)
            assert r.status_code < 400, r.text
            return r.json()

        monkeypatch.setattr("corelink_cli.cli._http_request", _fake_http)

        res_run = runner.invoke(
            corelink_cli,
            ["--json", "app", "run", str(REPO_ROOT / "fixtures" / "scale-demo.yaml"), "--executor", "docker"],
        )
        assert res_run.exit_code == 0, res_run.output
        inst_id = json.loads(res_run.output)["instance_id"]

        res_param = runner.invoke(corelink_cli, ["--json", "app", "set-param", inst_id, "scaler", "factor=9"])
        assert res_param.exit_code == 0, res_param.output
        assert json.loads(res_param.output)["parameters"]["factor"] == 9

        res_tog = runner.invoke(corelink_cli, ["--json", "app", "toggle", inst_id, "scaler", "--bypass"])
        assert res_tog.exit_code == 0, res_tog.output
        assert json.loads(res_tog.output)["is_active"] is False

        res_events = runner.invoke(corelink_cli, ["--json", "app", "events", inst_id])
        assert res_events.exit_code == 0, res_events.output
        ev_types = [e["event_type"] for e in json.loads(res_events.output)["events"]]
        assert "parameter_updated" in ev_types
        assert "plugin_toggled" in ev_types


class TestUsersAndACLs:
    def test_user_creation_and_acl_enforcement(self, isolated_env, monkeypatch: pytest.MonkeyPatch) -> None:
        client, _, _ = isolated_env
        monkeypatch.setenv("CORELINK_CONTROLLER_TOKEN", "root-secret")
        admin_hdr = {"Authorization": "Bearer root-secret"}

        alice = client.post("/api/v1/users", json={"username": "alice", "role": "user"}, headers=admin_hdr).json()
        bob = client.post("/api/v1/users", json={"username": "bob", "role": "user"}, headers=admin_hdr).json()
        alice_hdr = {"Authorization": f"Bearer {alice['token']}"}
        bob_hdr = {"Authorization": f"Bearer {bob['token']}"}

        # Alice launches an instance (owned by alice)
        run_resp = client.post(
            "/api/v1/apps/run",
            json={"template": _sample_template(), "executor": "docker"},
            headers=alice_hdr,
        )
        assert run_resp.status_code == 200
        inst_id = run_resp.json()["instance_id"]

        # Bob cannot view or mutate Alice's instance before ACL grant
        assert client.get(f"/api/v1/apps/{inst_id}/status", headers=bob_hdr).status_code == 403
        assert client.post(
            f"/api/v1/apps/{inst_id}/plugins/scaler/parameters",
            json={"parameters": {"factor": 9}},
            headers=bob_hdr,
        ).status_code == 403

        # Grant Bob 'viewer' -> can read status, still blocked from mutating or deleting
        grant_view = client.post(
            f"/api/v1/apps/{inst_id}/acl",
            json={"user_id": bob["user_id"], "permission": "viewer"},
            headers=alice_hdr,
        )
        assert grant_view.status_code == 200
        assert client.get(f"/api/v1/apps/{inst_id}/status", headers=bob_hdr).status_code == 200
        assert client.post(
            f"/api/v1/apps/{inst_id}/plugins/scaler/parameters",
            json={"parameters": {"factor": 9}},
            headers=bob_hdr,
        ).status_code == 403

        # Upgrade Bob to 'operator' -> can update params, still cannot delete
        assert client.post(
            f"/api/v1/apps/{inst_id}/acl",
            json={"user_id": bob["user_id"], "permission": "operator"},
            headers=alice_hdr,
        ).status_code == 200
        assert client.post(
            f"/api/v1/apps/{inst_id}/plugins/scaler/parameters",
            json={"parameters": {"factor": 9}},
            headers=bob_hdr,
        ).status_code == 200
        assert client.delete(f"/api/v1/apps/{inst_id}", headers=bob_hdr).status_code == 403

        # Owner Alice can delete cleanly
        assert client.delete(f"/api/v1/apps/{inst_id}", headers=alice_hdr).status_code == 200


class TestCoLocatedSharedMemoryPod:
    def test_k8s_pod_group_and_shm_env_wiring(
        self, isolated_env, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import subprocess
        from types import SimpleNamespace
        from executors.kubernetes import KubernetesExecutor

        client, _, _ = isolated_env
        k8s = KubernetesExecutor(namespace="corelink")
        monkeypatch.setattr(app_controller, "get_executor", lambda _name=None: k8s)

        captured = {}

        def fake_kubectl(cmd, **kwargs):
            if "apply" in cmd:
                captured["manifest"] = json.loads(kwargs["input"])
                return SimpleNamespace(returncode=0, stdout="pod created", stderr="")
            return SimpleNamespace(returncode=0, stdout='{"status":{"phase":"Running"}}', stderr="")

        monkeypatch.setattr(subprocess, "run", fake_kubectl)

        two_stage = {
            "apiVersion": "corelink.plugins/v1alpha1",
            "kind": "AppTemplate",
            "name": "colocated-chain",
            "version": "1.0.0",
            "inputs": {
                "sensor": {"schema": "corelink.example.numeric-reading/1", "encoding": "application/json", "required": True}
            },
            "plugins": {
                "stage1": {"plugin": "numeric-scale@1.0.0", "parameters": {"factor": 2}},
                "stage2": {"plugin": "numeric-scale@1.0.0", "parameters": {"factor": 3}},
            },
            "connections": [
                {"from": "inputs.sensor", "to": "stage1.reading"},
                {"from": "stage1.scaled", "to": "stage2.reading"},
            ],
            "outputs": {"result": {"from": "stage2.scaled"}},
        }
        resp = client.post(
            "/api/v1/apps/run",
            json={"template": two_stage, "executor": "kubernetes", "transport": "shm"},
        )
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["transport"] == "shm"
        assert len(set(data["containers"])) == 1

        containers = captured["manifest"]["spec"]["containers"]
        assert len(containers) == 2
        c1_env = {e["name"]: e["value"] for e in containers[0]["env"]}
        c2_env = {e["name"]: e["value"] for e in containers[1]["env"]}
        assert c1_env["SHM_OUT_SCALED"] == c2_env["SHM_IN_READING"]
        assert c1_env["SHM_DIR"] == "/dev/shm"

        events = client.get(f"/api/v1/apps/{data['instance_id']}/events").json()["events"]
        assert any(e["event_type"] == "pod_group_started" for e in events)


class TestJetStreamGpuS3AndHealth:
    def test_gpu_s3_and_jetstream_env_wiring(
        self, isolated_env, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client, fake_exec, _ = isolated_env
        gpu_manifest = _sample_manifest("gpu-vision", "1.0.0")
        gpu_manifest["resources"]["gpuCount"] = 2
        assert client.post("/api/v1/plugins/register", json=gpu_manifest).status_code == 200

        monkeypatch.setenv("S3_ENDPOINT", "http://127.0.0.1:9000")
        monkeypatch.setenv("S3_ACCESS_KEY", "minioadmin")
        monkeypatch.setenv("S3_SECRET_KEY", "minioadmin")
        monkeypatch.setenv("BLOB_INLINE_THRESHOLD_BYTES", "1024")

        tmpl = _sample_template(plugin_key="gpu-vision@1.0.0")
        resp = client.post(
            "/api/v1/apps/run",
            json={"template": tmpl, "executor": "docker", "broker_mode": "jetstream"},
        )
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["broker_mode"] == "jetstream"

        spec = fake_exec.started[0]
        assert spec.gpu == "2"
        assert spec.env_vars["BROKER_MODE"] == "jetstream"
        assert spec.env_vars["JETSTREAM_STREAM"] == f"workflow_{data['instance_id']}"
        assert spec.env_vars["IN_READING_CONSUMER"].startswith(f"plg-{data['instance_id']}")
        assert spec.env_vars["S3_ENDPOINT"] == "http://127.0.0.1:9000"
        assert spec.env_vars["S3_BUCKET"] == f"workspace-{data['instance_id']}"

        stats = client.get(f"/api/v1/apps/{data['instance_id']}/stream-stats")
        assert stats.status_code == 200
        assert stats.json()["stream"] == f"workflow_{data['instance_id']}"
