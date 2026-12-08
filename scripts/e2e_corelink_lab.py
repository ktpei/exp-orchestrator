"""Milestone 1 end-to-end check: CLI -> App Controller -> plugin container -> Corelink.

Runs one numeric-scale plugin through the real stack against a disposable,
loopback-only Corelink server, and checks the Milestone 1 exit test:

    corelink plugin register / app run   -> container launched with a scoped token
    source sends 4                       -> sink receives 8 (plus 5 fixtures)
    corelink app stop / app delete       -> container, token, workspace and the
                                            plugin's streams gone; borrowed input kept

The disposable server and the low-level Corelink test clients come from the
plugins repository's Milestone 0 lab (scripts/run_milestone0.py).

Requirements: Docker Desktop (plugin reaches the host via host.docker.internal),
the numeric-scale image built from the plugins repo, a server checkout with
the S9 Admin API (scoped app tokens) and its node_modules, Node 16, and this
repo's backend/.venv (fastapi, uvicorn, click, rich, pyyaml).

Run with the plugins repo's venv (it has `websockets`):

    /path/to/corelink-plugins-git/.venv/bin/python scripts/e2e_corelink_lab.py \
      --plugins-repo /path/to/corelink-plugins-git \
      --server-repo /path/to/corelink-server-with-s9 \
      --node /path/to/node16 --image corelink/numeric-scale:1.0.0-dev \
      --report /tmp/e2e-report.json

The report contains no tokens or secrets. Exit code 0 means every check passed.
"""

import argparse
import asyncio
import json
import os
import secrets
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import AsyncExitStack
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
BACKEND = REPO / "backend"
CLI = REPO / "corelink_cli" / "cli.py"


def http_json(method, url, body=None, headers=None, context=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    request = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        response = urllib.request.urlopen(request, context=context, timeout=timeout)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        raw = response.read()
        return response.status, (json.loads(raw) if raw else None)


def wait_for(predicate, timeout, what):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.2)
    raise RuntimeError(f"timed out waiting for {what}")


def run_cli(controller_url, *args):
    env = {k: v for k, v in os.environ.items() if not k.startswith("CORELINK_")}
    env["CORELINK_CONTROLLER_URL"] = controller_url
    env["PYTHONPATH"] = str(BACKEND)
    env["COLUMNS"] = "200"
    result = subprocess.run([str(BACKEND / ".venv/bin/python"), str(CLI), *args],
                            capture_output=True, text=True, env=env, timeout=180)
    return result.returncode, result.stdout + result.stderr


async def main(args):
    sys.path.insert(0, str(args.plugins_repo / "scripts"))
    import run_milestone0 as lab  # noqa: E402

    report = {"milestone": 1, "scope": "CLI -> controller -> container -> disposable Corelink server",
              "image": args.image, "checks": {}}
    checks = report["checks"]
    prefix = "e2e_" + secrets.token_hex(4)
    names = {"src_wf": prefix + "_src", "ctl_wf": prefix + "_ctl"}
    src_ws = names["src_wf"] + "_ws"
    src_owner = names["src_wf"] + "_owner"
    ctl_owner = names["ctl_wf"] + "_orchestrator"
    source_token = "!" + secrets.token_hex(24)
    admin_secret = secrets.token_hex(32)

    processes = []
    instance_id = None
    controller_url = None

    with tempfile.TemporaryDirectory(prefix="corelink-e2e-") as directory:
        workdir = Path(directory)
        server, ports, certificate, commit = lab.prepare_server(args.server_repo, workdir)
        report["server_commit"] = commit
        seed = workdir / "seed.json"
        seed.write_text(json.dumps({
            "admin_secret": admin_secret,
            "bundles": [
                {"workflow_id": names["src_wf"], "ttl_seconds": 3600,
                 "users": [{"username": src_owner, "password": secrets.token_hex(24),
                            "email": src_owner + "@example.invalid"}],
                 "workspaces": [{"name": src_ws, "owner": src_owner}],
                 "apps": [{"name": names["src_wf"] + "_source_app", "token": source_token,
                           "owner": src_owner}],
                 "app_workspace": [{"app": names["src_wf"] + "_source_app", "workspace": src_ws}]},
                {"workflow_id": names["ctl_wf"], "ttl_seconds": 3600,
                 "users": [{"username": ctl_owner, "password": secrets.token_hex(24),
                            "email": ctl_owner + "@example.invalid"}]},
                # The server's own logging app, as in the Milestone 0 lab seed.
                {"workflow_id": prefix + "_log", "ttl_seconds": 3600,
                 "users": [{"username": prefix + "_log_owner", "password": secrets.token_hex(24),
                            "email": prefix + "_log@example.invalid"}],
                 "workspaces": [{"name": prefix + "_log_ws", "owner": prefix + "_log_owner"}],
                 "apps": [{"name": prefix + "_log_app", "token": "!log",
                           "owner": prefix + "_log_owner"}],
                 "app_workspace": [{"app": prefix + "_log_app", "workspace": prefix + "_log_ws"}]},
            ],
            "extra_grants": [],
        }))
        seed.chmod(0o600)
        subprocess.run([args.node, str(args.plugins_repo / "scripts/prepare_lab.js"),
                        str(server), str(seed)], check=True, cwd=server)

        server_env = {k: v for k, v in os.environ.items()
                      if not k.startswith("CORELINK_") and k not in
                      ("NODE_CONFIG", "NODE_CONFIG_DIR", "NODE_OPTIONS", "NODE_ENV", "ENVIRONMENT")}
        server_env["CORELINK_ADMIN_SECRET"] = admin_secret
        context = ssl.create_default_context(cafile=str(certificate))
        admin_base = f"https://127.0.0.1:{ports['control']}"
        admin_headers = {"Authorization": "Bearer " + admin_secret}

        def admin(method, path, body=None):
            return http_json(method, admin_base + path, body, admin_headers, context)

        try:
            with (workdir / "server.log").open("w") as server_log:
                processes.append(subprocess.Popen(
                    [args.node, "--unhandled-rejections=strict", "corelink.js"], cwd=server,
                    env=server_env, stdin=subprocess.PIPE, stdout=server_log, stderr=server_log))
            wait_for(lambda: http_json("GET", admin_base + "/admin/health",
                                       context=context, timeout=1)[0] == 200, 20, "Corelink server")

            # App Controller (FastAPI) with the Admin API configured.
            controller_port = lab.free_port()
            controller_url = f"http://127.0.0.1:{controller_port}"
            controller_env = {k: v for k, v in os.environ.items() if not k.startswith("CORELINK_")}
            controller_env.update({
                "CORELINK_HOST": "host.docker.internal",     # as seen from the container
                "CORELINK_PORT": str(ports["control"]),
                "CORELINK_CA_FILE": str(certificate),          # mounted into the container
                "CORELINK_ADMIN_URL": admin_base,              # as seen from the controller
                "CORELINK_ADMIN_SECRET": admin_secret,
                "CORELINK_ADMIN_OWNER": ctl_owner,
                "CORELINK_ADMIN_CA_FILE": str(certificate),
            })
            with (workdir / "controller.log").open("w") as controller_log:
                processes.append(subprocess.Popen(
                    [str(BACKEND / ".venv/bin/python"), "-m", "uvicorn", "main:app",
                     "--host", "127.0.0.1", "--port", str(controller_port)],
                    cwd=BACKEND, env=controller_env, stdout=controller_log, stderr=controller_log))
            wait_for(lambda: http_json("GET", controller_url + "/api/v1/plugins", timeout=1)[0] == 200,
                     30, "App Controller")

            async with AsyncExitStack() as stack:
                source = await stack.enter_async_context(
                    lab.Control("127.0.0.1", ports["control"], context, source_token))
                registered = await source.sender(src_ws)
                if registered.get("statusCode") != 0:
                    raise RuntimeError("source sender registration failed")
                source_id = registered["streamID"]
                _, source_writer = await lab.open_data(registered["port"])

                files = workdir / "cli"
                files.mkdir()
                (files / "plugin.yaml").write_text(json.dumps({
                    "apiVersion": "corelink.plugins/v1alpha1", "kind": "Plugin",
                    "name": "numeric-scale", "version": "1.0.0-dev", "image": args.image,
                    "inputs": {"reading": {"schema": "corelink.example.numeric-reading/1",
                                           "encoding": "application/json", "required": True}},
                    "outputs": {"scaled": {"schema": "corelink.example.numeric-reading/1",
                                           "encoding": "application/json"}},
                    "parameters": {"factor": 2},
                    "resources": {"cpu": 1.0, "memoryMiB": 256, "gpuCount": 0},
                }))
                (files / "app.yaml").write_text(json.dumps({
                    "apiVersion": "corelink.plugins/v1alpha1", "kind": "AppTemplate",
                    "name": "scale-demo", "version": "1.0.0",
                    "inputs": {"sensor": {"schema": "corelink.example.numeric-reading/1",
                                          "encoding": "application/json"}},
                    "plugins": {"scaler": {"plugin": "numeric-scale@1.0.0-dev",
                                           "parameters": {"factor": 2}}},
                    "connections": [{"from": "inputs.sensor", "to": "scaler.reading"}],
                    "outputs": {"result": {"from": "scaler.scaled"}},
                }))
                (files / "bindings.yaml").write_text(json.dumps({
                    "apiVersion": "corelink.plugins/v1alpha1", "kind": "AppBindings",
                    "server": "e2e-lab",
                    "inputs": {"sensor": {"workspace": src_ws, "streamId": source_id}},
                }))

                rc, out = run_cli(controller_url, "plugin", "register", str(files / "plugin.yaml"))
                checks["cli_plugin_register"] = rc == 0

                started = time.monotonic()
                rc, run_out = run_cli(controller_url, "app", "run", str(files / "app.yaml"),
                                      "--bindings", str(files / "bindings.yaml"),
                                      "--executor", "docker")
                report["cli_run_seconds"] = round(time.monotonic() - started, 2)
                apps = http_json("GET", controller_url + "/api/v1/apps")[1] or []
                instance_id = apps[-1]["instance_id"] if apps else None
                checks["cli_app_run_ready"] = rc == 0 and "is READY" in run_out
                if not checks["cli_app_run_ready"] or not instance_id:
                    report["cli_run_tail"] = run_out[-2000:]
                    raise RuntimeError("corelink app run did not reach READY")

                status = http_json("GET", f"{controller_url}/api/v1/apps/{instance_id}/status")[1]
                output = status["outputs"]["result"]
                output_ws, output_id = output["workspace"], output["streamId"]
                scaler = status["plugins"]["scaler"]
                container_id = scaler["container_id"]
                app_name = f"{instance_id}-scaler-g1"
                report["instance"] = {"instance_id": instance_id, "output_workspace": output_ws,
                                      "output_stream_id": output_id, "input_stream_id": source_id}
                checks["status_ready_from_runtime_reports"] = (
                    status["status"] == "ready" and scaler.get("runtime", {}).get("state") == "ready")
                checks["output_id_from_registered_report"] = isinstance(output_id, int)

                # The controller minted a token scoped to exactly input + output workspaces.
                _, server_apps = admin("GET", "/admin/apps")
                plugin_app = next((a for a in server_apps if a["name"] == app_name), None)
                checks["scoped_token_created"] = plugin_app is not None
                plugin_token = plugin_app["token"] if plugin_app else None
                if plugin_token:
                    responses = json.dumps([
                        status, http_json("GET", controller_url + "/api/v1/apps")[1],
                        http_json("GET", f"{controller_url}/api/v1/apps/{instance_id}/logs")[1]])
                    checks["token_absent_from_controller_responses"] = plugin_token not in responses
                    checks["token_absent_from_cli_output"] = plugin_token not in run_out
                    inspect = subprocess.run(["docker", "inspect", "--format",
                                              "{{json .Config.Cmd}} {{json .Args}} {{json .Path}}",
                                              container_id], capture_output=True, text=True)
                    checks["token_absent_from_container_command"] = (
                        inspect.returncode == 0 and plugin_token not in inspect.stdout)
                    checks["controller_log_clean"] = (
                        plugin_token not in (workdir / "controller.log").read_text()
                        and admin_secret not in (workdir / "controller.log").read_text())

                # A sink (consumer) gets its own grant on the plugin's output workspace.
                _, sink_app = admin("POST", "/admin/apps",
                                    {"name": prefix + "_sink", "owner": ctl_owner,
                                     "workspaces": [output_ws]})
                sink = await stack.enter_async_context(
                    lab.Control("127.0.0.1", ports["control"], context, sink_app["token"]))
                subscribed = await sink.receiver(output_ws, output_id)
                if subscribed.get("statusCode") != 0:
                    raise RuntimeError("sink subscription failed")
                # Keep the writer referenced: a collected StreamWriter closes the socket.
                sink_reader, sink_writer = await lab.open_data(subscribed["port"],
                                                               subscribed["streamID"])

                warmup = await lab.exchange(source_writer, source_id, sink_reader, "warmup")
                checks["warmup_4_to_8"] = warmup is not None and warmup[2].get("value") == 8

                fixtures = args.plugins_repo / "examples/numeric_scale/fixtures"
                inputs = (fixtures / "input.jsonl").read_text().splitlines()
                expected = (fixtures / "expected.jsonl").read_text().splitlines()
                correct = 0
                latencies = []
                for sequence, (raw, wanted) in enumerate(zip(inputs, expected), 1):
                    header = {"phase": "fixture", "sequence": sequence, "label": "温度"}
                    sent_at = time.monotonic()
                    await lab.send_frame(source_writer, source_id, json.loads(raw), header)
                    while True:
                        _, got_header, got = await lab.frame(sink_reader)
                        if got_header.get("sequence") == sequence:
                            break
                    latencies.append((time.monotonic() - sent_at) * 1000)
                    if got == json.loads(wanted) and got_header.get("label") == "温度":
                        correct += 1
                checks["fixtures_correct_with_headers"] = correct == len(inputs) > 0
                report["pipeline"] = {"fixtures": len(inputs), "correct": correct,
                                      "latency_ms_mean": sum(latencies) / len(latencies),
                                      "note": "low-rate correctness run, not a benchmark"}

                # Stop through the CLI and verify every owned resource is gone.
                rc, stop_out = run_cli(controller_url, "app", "stop", instance_id)
                checks["cli_app_stop"] = rc == 0
                stopped = http_json("GET", f"{controller_url}/api/v1/apps/{instance_id}/status")[1]
                runtime = stopped["plugins"]["scaler"].get("runtime", {})
                counters = runtime.get("counters", {})
                checks["runtime_drained_on_stop"] = (
                    runtime.get("state") == "stopped" and runtime.get("discarded") == 0
                    and counters.get("accepted") == counters.get("emitted") == len(inputs) + 1)
                ps = subprocess.run(["docker", "ps", "-a", "-q", "--no-trunc", "--filter",
                                     f"id={container_id}"], capture_output=True, text=True)
                checks["container_removed"] = ps.returncode == 0 and not ps.stdout.strip()
                _, server_apps = admin("GET", "/admin/apps")
                checks["token_revoked"] = all(a["name"] != app_name for a in server_apps)
                _, workspaces = admin("GET", "/admin/workspaces")
                checks["output_workspace_deleted"] = all(w["name"] != output_ws for w in workspaces)
                _, streams = admin("GET", "/admin/streams")
                plugin_receiver = runtime.get("receiver_id")
                checks["plugin_streams_removed"] = plugin_receiver is not None and all(
                    not (s["kind"] == "source" and s["workspace"] == output_ws)
                    and str(s["streamID"]) != str(plugin_receiver)
                    for s in streams)
                checks["borrowed_input_survives"] = any(int(s["streamID"]) == source_id
                                                        for s in streams)
                if plugin_token:
                    try:
                        async with lab.Control("127.0.0.1", ports["control"], context, plugin_token):
                            checks["revoked_token_login_denied"] = False
                    except lab.AuthDenied:
                        checks["revoked_token_login_denied"] = True

                rc, _ = run_cli(controller_url, "app", "delete", instance_id)
                checks["cli_app_delete"] = rc == 0 and http_json(
                    "GET", f"{controller_url}/api/v1/apps/{instance_id}/status")[0] == 404
                instance_id = None
        except Exception as error:
            report["error"] = f"{type(error).__name__}: {error}"
            # Log tails go to stderr only, never into the report: they may hold tokens.
            for name in ("server.log", "controller.log"):
                path = workdir / name
                if path.exists():
                    tail = path.read_text(errors="replace").splitlines()[-25:]
                    print(f"--- {name} (tail) ---", *tail, sep="\n", file=sys.stderr)
        finally:
            if instance_id and controller_url:
                try:  # best effort: release whatever the controller still owns
                    http_json("DELETE", f"{controller_url}/api/v1/apps/{instance_id}", timeout=60)
                except Exception:
                    pass
            for process in reversed(processes):
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
            leftover = subprocess.run(["docker", "ps", "-a", "-q", "--filter", "name=orch-"],
                                      capture_output=True, text=True).stdout.split()
            report["leftover_orch_containers"] = len(leftover)

    report["passed"] = bool(checks) and all(checks.values()) and "error" not in report
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plugins-repo", required=True, type=Path)
    parser.add_argument("--server-repo", required=True, type=Path)
    parser.add_argument("--node", default="node")
    parser.add_argument("--image", default="corelink/numeric-scale:1.0.0-dev")
    parser.add_argument("--report", type=Path, default=Path("e2e-report.json"))
    raise SystemExit(asyncio.run(main(parser.parse_args())))
