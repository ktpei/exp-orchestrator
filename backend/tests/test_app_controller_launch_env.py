"""Tests for the App Controller's runtime launch contract (v0).

The plugin runtime (corelink-plugins examples/numeric_scale/corelink_plugin.py)
reads exactly CORELINK_HOST, CORELINK_PORT, CORELINK_APP_TOKEN,
CORELINK_INPUT_WORKSPACE, CORELINK_INPUT_STREAM_ID, CORELINK_OUTPUT_WORKSPACE,
plus optional CORELINK_CA_FILE and CORELINK_<PARAM>.
"""

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app_controller  # noqa: E402
from app_controller import build_launch_env  # noqa: E402
from main import app  # noqa: E402

client = TestClient(app)

TEMPLATE = {
    "apiVersion": "corelink.plugins/v1alpha1",
    "kind": "AppTemplate",
    "name": "scale-demo",
    "version": "1.0.0",
    "inputs": {"sensor": {"schema": "corelink.example.numeric-reading/1", "encoding": "application/json"}},
    "plugins": {"scaler": {"plugin": "numeric-scale@1.0.0", "parameters": {"factor": 3}}},
    "connections": [{"from": "inputs.sensor", "to": "scaler.reading"}],
    "outputs": {"result": {"from": "scaler.scaled"}},
}

BINDINGS = {
    "apiVersion": "corelink.plugins/v1alpha1",
    "kind": "AppBindings",
    "server": "lab-corelink",
    "inputs": {"sensor": {"workspace": "robot-1-sensors", "streamId": 1234}},
}

PLUGIN = {
    "parameters": {"factor": 3},
    "inputs": {"reading": {}},
    "outputs": {"scaled": {}},
}

CONNECTIONS = [{"from": "inputs.sensor", "to": "scaler.reading"}]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("CORELINK_HOST", "CORELINK_PORT", "CORELINK_CA_FILE", "CORELINK_APP_TOKEN"):
        monkeypatch.delenv(name, raising=False)


class TestBuildLaunchEnv:
    def test_uses_runtime_contract_names_only(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("CORELINK_HOST", "corelink.example.org")
        monkeypatch.setenv("CORELINK_PORT", "20012")
        streams = {"inputs.sensor": {"workspace": "robot-1-sensors", "streamId": 1234}}

        env, missing = build_launch_env("scaler", PLUGIN, CONNECTIONS, streams, "scale-demo-app-1")

        assert env == {
            "CORELINK_FACTOR": "3",
            "CORELINK_HOST": "corelink.example.org",
            "CORELINK_PORT": "20012",
            "CORELINK_INPUT_WORKSPACE": "robot-1-sensors",
            "CORELINK_INPUT_STREAM_ID": "1234",
            "CORELINK_OUTPUT_WORKSPACE": "scale-demo-app-1",
        }
        # Token provisioning is not implemented, so the token is the only gap.
        assert missing == ["CORELINK_APP_TOKEN"]

    def test_passes_ca_file_through_when_configured(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("CORELINK_CA_FILE", "/etc/corelink/ca.pem")
        env, _ = build_launch_env("scaler", PLUGIN, CONNECTIONS, {}, "ws")
        assert env["CORELINK_CA_FILE"] == "/etc/corelink/ca.pem"

    def test_unknown_input_stream_is_missing_not_guessed(self) -> None:
        env, missing = build_launch_env("scaler", PLUGIN, CONNECTIONS, {}, "ws")
        assert "CORELINK_INPUT_STREAM_ID" not in env
        assert "CORELINK_INPUT_WORKSPACE" not in env
        assert {"CORELINK_INPUT_STREAM_ID", "CORELINK_INPUT_WORKSPACE"} <= set(missing)

    def test_upstream_plugin_output_without_actual_id_is_missing(self) -> None:
        conns = [{"from": "first.scaled", "to": "scaler.reading"}]
        streams = {"first.scaled": {"workspace": "ws", "streamId": None}}
        env, missing = build_launch_env("scaler", PLUGIN, conns, streams, "ws")
        assert "CORELINK_INPUT_STREAM_ID" not in env
        assert "CORELINK_INPUT_STREAM_ID" in missing

    def test_contract_settings_win_over_parameters(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("CORELINK_HOST", "real-host")
        plugin = {**PLUGIN, "parameters": {"host": "from-param"}}
        env, _ = build_launch_env("scaler", plugin, CONNECTIONS, {}, "ws")
        assert env["CORELINK_HOST"] == "real-host"


class TestPlanContractChecks:
    def test_fixture_plans_cleanly(self) -> None:
        resp = client.post("/api/v1/apps/plan", json={"template": TEMPLATE, "bindings": BINDINGS})
        body = resp.json()
        assert resp.status_code == 200
        assert body["status"] == "ready_to_deploy", body["errors"]

    def test_reserved_parameter_name_is_an_error(self) -> None:
        tmpl = {**TEMPLATE, "plugins": {"scaler": {"plugin": "numeric-scale@1.0.0", "parameters": {"host": "x"}}}}
        body = client.post("/api/v1/apps/plan", json={"template": tmpl}).json()
        assert body["status"] == "failed_validation"
        assert any("reserved runtime launch settings" in e for e in body["errors"])

    def test_multi_port_plugin_is_an_error(self) -> None:
        manifest = {
            "name": "two-in",
            "version": "1.0.0",
            "image": "example/two-in:1.0.0",
            "inputs": {
                "a": {"schema": "s/1", "required": True},
                "b": {"schema": "s/1", "required": True},
            },
            "outputs": {"out": {"schema": "s/1"}},
        }
        assert client.post("/api/v1/plugins/register", json=manifest).status_code == 200
        try:
            tmpl = {
                **TEMPLATE,
                "plugins": {"merge": {"plugin": "two-in@1.0.0"}},
                "inputs": {"sensor": {"schema": "s/1"}},
                "connections": [{"from": "inputs.sensor", "to": "merge.a"}],
                "outputs": {"result": {"from": "merge.out"}},
            }
            body = client.post("/api/v1/apps/plan", json={"template": tmpl}).json()
            assert any("exactly one input and one output" in e for e in body["errors"])
        finally:
            app_controller._plugin_registry.pop("two-in@1.0.0", None)

    def test_plugin_to_plugin_connection_warns(self) -> None:
        tmpl = {
            **TEMPLATE,
            "plugins": {
                "first": {"plugin": "numeric-scale@1.0.0"},
                "second": {"plugin": "numeric-scale@1.0.0"},
            },
            "connections": [
                {"from": "inputs.sensor", "to": "first.reading"},
                {"from": "first.scaled", "to": "second.reading"},
            ],
            "outputs": {"result": {"from": "second.scaled"}},
        }
        body = client.post("/api/v1/apps/plan", json={"template": tmpl}).json()
        assert body["status"] == "ready_to_deploy"
        assert any("ready-gated launch ordering is not implemented" in w for w in body["warnings"])


class TestRunLaunchContract:
    def test_run_without_token_is_blocked_and_not_launched(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("CORELINK_HOST", "corelink.example.org")
        monkeypatch.setenv("CORELINK_PORT", "20012")

        resp = client.post(
            "/api/v1/apps/run", json={"template": TEMPLATE, "bindings": BINDINGS, "executor": "noop"}
        )
        body = resp.json()
        assert body["status"] == "failed"
        assert body["containers"] == []
        assert body["outputs"]["result"]["streamId"] is None

        status = client.get(f"/api/v1/apps/{body['instance_id']}/status").json()
        scaler = status["plugins"]["scaler"]
        assert scaler["status"] == "blocked"
        assert scaler["container_id"] is None
        assert scaler["missing_launch_settings"] == ["CORELINK_APP_TOKEN"]
        assert scaler["env"]["CORELINK_INPUT_STREAM_ID"] == "1234"
        assert not any(k in scaler["env"] for k in ("WORKSPACE", "INSTANCE_ID", "NODE_ID", "FACTOR"))
        assert not any(k.startswith(("IN_", "OUT_")) for k in scaler["env"])

        client.delete(f"/api/v1/apps/{body['instance_id']}")

    def test_secret_settings_are_redacted_in_status(self) -> None:
        env = {"CORELINK_APP_TOKEN": "secret-value", "CORELINK_HOST": "h"}
        redacted = app_controller._redact_launch_env(env)
        assert redacted == {"CORELINK_APP_TOKEN": "<redacted>", "CORELINK_HOST": "h"}
