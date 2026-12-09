#!/usr/bin/env python3
"""Corelink CLI - Management tool for Corelink Plugin Framework (v1alpha1).

Commands:
  corelink plugin init <name>
  corelink plugin validate <file>
  corelink plugin register <file>
  corelink plugin list
  corelink app validate <file>
  corelink app plan <file> [--bindings <file>]
  corelink app run <file> [--bindings <file>] [--executor docker|local|noop] [--sharing-mode dedicated|shared|hybrid] [--wait]
  corelink app status <instance_id>
  corelink app logs <instance_id> [--plugin <name>]
  corelink app events <instance_id>
  corelink app set-param <instance_id> <plugin_alias> key=value...
  corelink app toggle <instance_id> <plugin_alias> --active|--bypass
  corelink app containers
  corelink app stop <instance_id>
  corelink app delete <instance_id>
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

import click
import yaml
from rich import box
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "backend"))
from app_schemas import AppBindings, AppTemplate, PluginManifest

console = Console()
DEFAULT_CONTROLLER_URL = os.environ.get("CORELINK_CONTROLLER_URL", "http://localhost:8000")
DEFAULT_CONTROLLER_TOKEN = os.environ.get("CORELINK_CONTROLLER_TOKEN", "")


def _http_request(
    endpoint: str,
    method: str = "GET",
    data: Optional[Dict[str, Any]] = None,
    controller_url: str = DEFAULT_CONTROLLER_URL,
    token: str = DEFAULT_CONTROLLER_TOKEN,
) -> Any:
    """Communicate with App Controller REST API."""
    url = f"{controller_url.rstrip('/')}{endpoint}"
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = json.dumps(data).encode("utf-8") if data is not None else None
    req = urllib.request.Request(url, data=body, headers=headers, method=method)

    parsed = urllib.parse.urlparse(url)
    opener = (
        urllib.request.build_opener(urllib.request.ProxyHandler({}))
        if parsed.hostname in ("localhost", "127.0.0.1", "::1")
        else urllib.request.build_opener()
    )

    try:
        with opener.open(req, timeout=15) as resp:
            resp_body = resp.read().decode("utf-8")
            return json.loads(resp_body) if resp_body else {}
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8")
        try:
            err_json = json.loads(err_body)
            detail = err_json.get("detail", err_body)
        except Exception:
            detail = err_body
        raise click.ClickException(f"Controller error ({e.code}): {detail}")
    except urllib.error.URLError as e:
        raise click.ClickException(
            f"Failed to connect to App Controller at {controller_url}: {e.reason}"
        )


def _req_ctx(ctx: click.Context, endpoint: str, method: str = "GET", data: Optional[Dict[str, Any]] = None) -> Any:
    return _http_request(
        endpoint,
        method=method,
        data=data,
        controller_url=ctx.obj["CONTROLLER_URL"],
        token=ctx.obj["TOKEN"],
    )


def _parse_param_value(raw: str) -> Any:
    lowered = raw.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        pass
    return raw


def _emit_json(data: Any) -> None:
    click.echo(json.dumps(data, indent=2))


# ===========================================================================
# Root CLI Group
# ===========================================================================

@click.group()
@click.version_option(version="0.2.0", prog_name="corelink")
@click.option("--controller", default=DEFAULT_CONTROLLER_URL, help="App Controller API URL")
@click.option("--token", default=DEFAULT_CONTROLLER_TOKEN, help="Controller Bearer API token")
@click.option("--json", "as_json", is_flag=True, default=False, help="Output structured JSON")
@click.pass_context
def cli(ctx: click.Context, controller: str, token: str, as_json: bool) -> None:
    """Corelink Plugin Framework CLI tool."""
    ctx.ensure_object(dict)
    ctx.obj["CONTROLLER_URL"] = controller
    ctx.obj["TOKEN"] = token
    ctx.obj["JSON"] = as_json


# ===========================================================================
# PLUGIN Subcommands
# ===========================================================================

@cli.group(name="plugin")
def plugin_group() -> None:
    """Manage and author Corelink plugins."""


@plugin_group.command(name="init")
@click.argument("name")
@click.pass_context
def plugin_init(ctx: click.Context, name: str) -> None:
    """Scaffold a runnable plugin directory with manifest, NATS/HTTP runtime, and Dockerfile."""
    target_dir = Path(name)
    if target_dir.exists():
        raise click.ClickException(f"Directory '{name}' already exists.")

    target_dir.mkdir(parents=True)
    manifest_content = {
        "apiVersion": "corelink.plugins/v1alpha1",
        "kind": "Plugin",
        "name": name,
        "version": "1.0.0",
        "description": f"Corelink plugin: {name}",
        "image": f"registry.example.org/corelink/{name}:1.0.0",
        "inputs": {
            "input_data": {
                "schema": f"corelink.{name}/v1",
                "encoding": "application/json",
                "required": True,
            }
        },
        "outputs": {
            "output_data": {
                "schema": f"corelink.{name}/v1",
                "encoding": "application/json",
            }
        },
        "parameters": {"multiplier": 1.0},
        "resources": {"cpu": 1.0, "memoryMiB": 256, "gpuCount": 0},
        "processing": {
            "queueMessages": 16,
            "queueBytes": 1048576,
            "overflow": "fail",
            "state": "stateless",
            "maxSessions": 1,
        },
    }

    manifest_path = target_dir / "plugin.yaml"
    with open(manifest_path, "w") as f:
        yaml.dump(manifest_content, f, sort_keys=False)

    py_content = f'''"""Runnable Corelink plugin entry point for {name}."""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager

import nats
import uvicorn
from fastapi import FastAPI
from fastapi.responses import JSONResponse

NODE_ID = os.environ.get("NODE_ID", "{name}")
CONTROL_SUBJECT = os.environ.get("CONTROL_SUBJECT", "")
_params = {{"multiplier": float(os.environ.get("PARAM_MULTIPLIER", "1.0"))}}
_is_active = os.environ.get("IS_ACTIVE", "true").lower() == "true"
_nc: nats.NATS | None = None
_connected = False


def _discover_streams(prefix: str) -> dict[str, str]:
    return {{
        k[len(prefix):-len("_STREAM_ID")].lower(): v
        for k, v in os.environ.items()
        if k.startswith(prefix) and k.endswith("_STREAM_ID")
    }}


def transform(payload: dict) -> dict:
    if not _is_active:
        return payload
    return {{**payload, "multiplier": _params["multiplier"], "node_id": NODE_ID}}


async def _on_control(msg) -> None:
    global _is_active
    cmd = json.loads(msg.data.decode("utf-8"))
    if cmd.get("type") == "set_parameters":
        _params.update(cmd.get("parameters", {{}}))
    elif cmd.get("type") == "toggle_active":
        _is_active = bool(cmd.get("is_active", True))


async def _nats_loop() -> None:
    global _nc, _connected
    nats_url = os.environ.get("NATS_URL", "")
    if not nats_url:
        _connected = True
        return
    in_streams = _discover_streams("IN_")
    out_streams = _discover_streams("OUT_")
    _nc = await nats.connect(nats_url, token=os.environ.get("NATS_TOKEN") or None)
    _connected = True

    async def _on_message(msg) -> None:
        data = json.loads(msg.data.decode("utf-8"))
        out = json.dumps(transform(data)).encode("utf-8")
        for subject in out_streams.values():
            await _nc.publish(subject, out)

    for subject in in_streams.values():
        await _nc.subscribe(subject, cb=_on_message)
    if CONTROL_SUBJECT:
        await _nc.subscribe(CONTROL_SUBJECT, cb=_on_control)
    await asyncio.sleep(float("inf"))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task = asyncio.create_task(_nats_loop())
    yield
    task.cancel()
    if _nc is not None:
        await _nc.drain()


app = FastAPI(title="{name}", lifespan=lifespan)


@app.get("/health")
def health():
    if not _connected:
        return JSONResponse(status_code=503, content={{"status": "not_ready"}})
    return {{"status": "ready", "node_id": NODE_ID, "is_active": _is_active, "parameters": _params}}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
'''
    with open(target_dir / "main.py", "w") as f:
        f.write(py_content)

    req_content = "fastapi>=0.115.0\nuvicorn>=0.30.0\nnats-py>=2.9.0\n"
    with open(target_dir / "requirements.txt", "w") as f:
        f.write(req_content)

    dockerfile_content = (
        "FROM python:3.11-slim\n"
        "WORKDIR /app\n"
        "COPY requirements.txt .\n"
        "RUN pip install --no-cache-dir -r requirements.txt\n"
        "COPY plugin.yaml main.py .\n"
        "EXPOSE 8080\n"
        'CMD ["python", "main.py"]\n'
    )
    with open(target_dir / "Dockerfile", "w") as f:
        f.write(dockerfile_content)

    if ctx.obj["JSON"]:
        _emit_json({"created": str(target_dir), "files": ["plugin.yaml", "main.py", "requirements.txt", "Dockerfile"]})
        return

    console.print(f"[bold green]✔[/bold green] Created runnable plugin project [bold]{name}[/bold]:")
    for fname in ("plugin.yaml", "main.py", "requirements.txt", "Dockerfile"):
        console.print(f"  • {target_dir / fname}")


@plugin_group.command(name="validate")
@click.argument("file", type=click.Path(exists=True))
@click.pass_context
def plugin_validate(ctx: click.Context, file: str) -> None:
    """Validate a plugin manifest against the v1alpha1 contract."""
    with open(file, "r") as f:
        data = yaml.safe_load(f)

    try:
        manifest = PluginManifest.model_validate(data)
    except Exception as e:
        raise click.ClickException(f"Validation failed:\n{e}")

    if ctx.obj["JSON"]:
        _emit_json({"valid": True, "manifest": manifest.model_dump(by_alias=True)})
        return

    console.print(Panel(
        f"[bold green]✔ Valid Plugin Manifest[/bold green]\n\n"
        f"  [bold]Name:[/bold] {manifest.name}\n"
        f"  [bold]Version:[/bold] {manifest.version}\n"
        f"  [bold]Image:[/bold] {manifest.image}\n"
        f"  [bold]Inputs:[/bold] {list(manifest.inputs.keys())}\n"
        f"  [bold]Outputs:[/bold] {list(manifest.outputs.keys())}\n"
        f"  [bold]Max Sessions:[/bold] {manifest.processing.maxSessions}\n"
        f"  [bold]CPU / RAM:[/bold] {manifest.resources.cpu} core(s), {manifest.resources.memoryMiB} MiB",
        title="Plugin Validation",
        border_style="green",
    ))


@plugin_group.command(name="register")
@click.argument("file", type=click.Path(exists=True))
@click.pass_context
def plugin_register(ctx: click.Context, file: str) -> None:
    """Register a plugin manifest with the App Controller catalog."""
    with open(file, "r") as f:
        data = yaml.safe_load(f)

    manifest = PluginManifest.model_validate(data)
    resp = _req_ctx(ctx, "/api/v1/plugins/register", method="POST", data=manifest.model_dump(by_alias=True))
    if ctx.obj["JSON"]:
        _emit_json(resp)
        return
    console.print(f"[bold green]✔[/bold green] {resp.get('message', 'Plugin registered')}")


@plugin_group.command(name="list")
@click.pass_context
def plugin_list(ctx: click.Context) -> None:
    """List all available plugins registered in the catalog."""
    plugins = _req_ctx(ctx, "/api/v1/plugins", method="GET")
    if ctx.obj["JSON"]:
        _emit_json(plugins)
        return

    table = Table(title="Registered Plugins Catalog", box=box.ROUNDED)
    table.add_column("Plugin Key", style="cyan", no_wrap=True)
    table.add_column("Image", style="magenta")
    table.add_column("Inputs", style="green")
    table.add_column("Outputs", style="yellow")
    table.add_column("Resources", style="white")

    for p in plugins:
        res = f"{p['resources']['cpu']} cpu, {p['resources']['memoryMiB']}MiB"
        table.add_row(
            p["key"],
            p["image"],
            ", ".join(p["inputs"]) or "(none)",
            ", ".join(p["outputs"]) or "(none)",
            res,
        )
    console.print(table)


# ===========================================================================
# APP Subcommands
# ===========================================================================

@cli.group(name="app")
def app_group() -> None:
    """Plan, run, inspect, and manage App instances."""


@app_group.command(name="validate")
@click.argument("template_file", type=click.Path(exists=True))
@click.pass_context
def app_validate(ctx: click.Context, template_file: str) -> None:
    """Validate an AppTemplate file syntax and structure."""
    with open(template_file, "r") as f:
        data = yaml.safe_load(f)

    try:
        tmpl = AppTemplate.model_validate(data)
    except Exception as e:
        raise click.ClickException(f"Template validation failed:\n{e}")

    if ctx.obj["JSON"]:
        _emit_json({"valid": True, "template": tmpl.model_dump(by_alias=True)})
        return

    console.print(f"[bold green]✔ AppTemplate '{tmpl.name}' (v{tmpl.version}) is valid![/bold green]")
    console.print(f"  • Plugins: {list(tmpl.plugins.keys())}")
    console.print(f"  • Connections: {len(tmpl.connections)}")
    console.print(f"  • External Inputs: {list(tmpl.inputs.keys())}")
    console.print(f"  • External Outputs: {list(tmpl.outputs.keys())}")


@app_group.command(name="plan")
@click.argument("template_file", type=click.Path(exists=True))
@click.option("--bindings", type=click.Path(exists=True), default=None, help="Optional AppBindings file")
@click.pass_context
def app_plan(ctx: click.Context, template_file: str, bindings: Optional[str]) -> None:
    """Plan an App deployment without launching containers or provisioning resources."""
    with open(template_file, "r") as f:
        tmpl_data = yaml.safe_load(f)
    tmpl = AppTemplate.model_validate(tmpl_data)

    bindings_data = None
    if bindings:
        with open(bindings, "r") as f:
            bindings_data = yaml.safe_load(f)
        AppBindings.model_validate(bindings_data)

    payload = {"template": tmpl.model_dump(by_alias=True), "bindings": bindings_data}
    resp = _req_ctx(ctx, "/api/v1/apps/plan", method="POST", data=payload)

    if ctx.obj["JSON"]:
        _emit_json(resp)
        if resp.get("errors"):
            raise SystemExit(1)
        return

    if resp.get("errors"):
        console.print("[bold red]Plan Errors:[/bold red]")
        for err in resp["errors"]:
            console.print(f"  ✖ {err}")
        raise click.ClickException("Planning failed with validation errors.")

    console.print(Panel(
        f"[bold cyan]App Template:[/bold cyan] {resp['template_name']} (v{resp['template_version']})\n"
        f"[bold cyan]Status:[/bold cyan] [green]{resp['status'].upper()}[/green]\n"
        f"[bold cyan]Total Resources:[/bold cyan] {resp['total_resources']['cpu']} CPU(s), {resp['total_resources']['memoryMiB']} MiB RAM",
        title="Deployment Plan",
        border_style="cyan",
    ))

    conn_table = Table(title="Resolved Connections & Compatibility", box=box.SIMPLE_HEAD)
    conn_table.add_column("From", style="yellow")
    conn_table.add_column("To", style="green")
    conn_table.add_column("Schema Identifier", style="cyan")
    conn_table.add_column("Encoding", style="white")
    for c in resp["resolved_connections"]:
        conn_table.add_row(c["from"], c["to"], c["schema"] or "(unspecified)", c["encoding"] or "(unspecified)")
    console.print(conn_table)

    plug_table = Table(title="Resolved Plugins", box=box.SIMPLE_HEAD)
    plug_table.add_column("Alias", style="bold")
    plug_table.add_column("Plugin Reference", style="cyan")
    plug_table.add_column("Container Image", style="magenta")
    plug_table.add_column("Parameters", style="white")
    for alias, p in resp["resolved_plugins"].items():
        plug_table.add_row(alias, p["plugin_key"], p["image"], str(p["parameters"]))
    console.print(plug_table)
    console.print("[bold green]✔ Plan is ready to deploy.[/bold green]")


@app_group.command(name="run")
@click.argument("template_file", type=click.Path(exists=True))
@click.option("--bindings", type=click.Path(exists=True), required=False, help="Path to AppBindings YAML file")
@click.option("--executor", default="docker", type=click.Choice(["docker", "local", "kubernetes", "k8s", "noop"]), help="Execution backend")
@click.option("--sharing-mode", default="dedicated", type=click.Choice(["dedicated", "shared", "hybrid"]), help="Container sharing strategy")
@click.option("--transport", default="broker", type=click.Choice(["broker", "shm"]), help="Inter-plugin transport (broker or co-located shm)")
@click.option("--broker-mode", default="core", type=click.Choice(["core", "jetstream"]), help="NATS broker mode (core or jetstream)")
@click.option("--session-id", default=None, help="Optional session ID for multi-session routing")
@click.option("--wait/--no-wait", default=True, help="Wait until instance is ready before returning")
@click.pass_context
def app_run(
    ctx: click.Context,
    template_file: str,
    bindings: Optional[str],
    executor: str,
    sharing_mode: str,
    transport: str,
    broker_mode: str,
    session_id: Optional[str],
    wait: bool,
) -> None:
    """Deploy and run an App instance."""
    with open(template_file, "r") as f:
        tmpl_data = yaml.safe_load(f)
    tmpl = AppTemplate.model_validate(tmpl_data)

    bindings_data = None
    if bindings:
        with open(bindings, "r") as f:
            bindings_data = yaml.safe_load(f)
        AppBindings.model_validate(bindings_data)

    payload = {
        "template": tmpl.model_dump(by_alias=True),
        "bindings": bindings_data,
        "executor": executor,
        "sharing_mode": sharing_mode,
        "transport": transport,
        "broker_mode": broker_mode,
        "session_id": session_id,
    }

    if not ctx.obj["JSON"]:
        console.print(f"[bold cyan]→ Submitting App '{tmpl.name}' to controller...[/bold cyan]")

    resp = _req_ctx(ctx, "/api/v1/apps/run", method="POST", data=payload)
    inst_id = resp["instance_id"]

    if wait:
        final_status = resp.get("status")
        for _ in range(10):
            status_resp = _req_ctx(ctx, f"/api/v1/apps/{inst_id}/status", method="GET")
            final_status = status_resp.get("status")
            if final_status == "ready":
                break
            if final_status in ("failed", "degraded", "stopped"):
                raise click.ClickException(
                    f"Instance '{inst_id}' entered '{final_status}' state."
                )
            time.sleep(1)
        if final_status != "ready":
            raise click.ClickException(
                f"Timed out waiting for instance '{inst_id}' to become ready (status: {final_status})."
            )

    if ctx.obj["JSON"]:
        _emit_json(resp)
        return

    console.print(
        f"[bold green]✔ Instance '{inst_id}' is READY![/bold green] "
        f"(Workspace: {resp['workspace']}, Session: {resp.get('session_id')})"
    )
    if resp.get("outputs"):
        console.print("\n[bold]Published Outputs:[/bold]")
        for out_name, out_info in resp["outputs"].items():
            console.print(
                f"  • [bold yellow]{out_name}[/bold yellow] ──► Stream ID: "
                f"[bold cyan]{out_info['streamId']}[/bold cyan] (Workspace: {out_info['workspace']})"
            )
    console.print(f"\nTo view status: [bold]corelink app status {inst_id}[/bold]")
    console.print(f"To stop app:    [bold]corelink app stop {inst_id}[/bold]")


@app_group.command(name="status")
@click.argument("instance_id")
@click.pass_context
def app_status(ctx: click.Context, instance_id: str) -> None:
    """Inspect the status and readiness of an App instance."""
    inst = _req_ctx(ctx, f"/api/v1/apps/{instance_id}/status", method="GET")
    if ctx.obj["JSON"]:
        _emit_json(inst)
        return

    status_color = "green" if inst["status"] == "ready" else "yellow" if inst["status"] == "starting" else "red"
    console.print(Panel(
        f"[bold]Instance ID:[/bold] {inst['instance_id']}\n"
        f"[bold]Template:[/bold]    {inst['template_name']} (v{inst['template_version']})\n"
        f"[bold]Status:[/bold]      [{status_color}]{inst['status'].upper()}[/{status_color}]\n"
        f"[bold]Session ID:[/bold]  {inst.get('session_id') or '-'}\n"
        f"[bold]Created At:[/bold]  {inst['created_at']}\n"
        f"[bold]Workspace:[/bold]   {inst['workspace']}\n"
        f"[bold]Executor:[/bold]    {inst['executor']}",
        title=f"Instance Status: {instance_id}",
        border_style=status_color,
    ))

    table = Table(title="Plugins Status", box=box.ROUNDED)
    table.add_column("Plugin Alias", style="bold")
    table.add_column("Image", style="magenta")
    table.add_column("Status", style="green")
    table.add_column("Active", style="cyan")
    table.add_column("Shared", style="yellow")
    table.add_column("Parameters", style="white")
    for alias, p in inst.get("plugins", {}).items():
        table.add_row(
            alias,
            p["image"],
            p["status"].upper(),
            "yes" if p.get("is_active", True) else "bypassed",
            "yes" if p.get("is_shared", False) else "no",
            str(p.get("parameters", {})),
        )
    console.print(table)


@app_group.command(name="logs")
@click.argument("instance_id")
@click.option("--plugin", default=None, help="Filter logs by plugin alias")
@click.option("--tail", default=50, help="Number of trailing log lines")
@click.pass_context
def app_logs(ctx: click.Context, instance_id: str, plugin: Optional[str], tail: int) -> None:
    """Fetch logs from an App instance or specific plugin."""
    query = f"?tail={tail}" + (f"&plugin={plugin}" if plugin else "")
    data = _req_ctx(ctx, f"/api/v1/apps/{instance_id}/logs{query}", method="GET")
    if ctx.obj["JSON"]:
        _emit_json(data)
        return

    console.print(f"[bold cyan]=== Logs for {data['instance_id']} ({data['plugin']}) ===[/bold cyan]")
    if not data.get("logs"):
        console.print("(no log lines available)")
        return
    for line in data["logs"]:
        console.print(line)


@app_group.command(name="events")
@click.argument("instance_id")
@click.pass_context
def app_events(ctx: click.Context, instance_id: str) -> None:
    """View persisted lifecycle and control-plane audit events for an App instance."""
    data = _req_ctx(ctx, f"/api/v1/apps/{instance_id}/events", method="GET")
    if ctx.obj["JSON"]:
        _emit_json(data)
        return

    console.print(f"[bold cyan]=== Lifecycle Events for {instance_id} ===[/bold cyan]")
    for ev in data.get("events", []):
        console.print(
            f"  • [{ev['timestamp']}] [{ev['level']}] ({ev['event_type']}) {ev['message']}"
        )


@app_group.command(name="set-param")
@click.argument("instance_id")
@click.argument("plugin_alias")
@click.argument("assignments", nargs=-1, required=True)
@click.pass_context
def app_set_param(
    ctx: click.Context, instance_id: str, plugin_alias: str, assignments: List[str]
) -> None:
    """Update runtime parameters on a running plugin (e.g. factor=4)."""
    params: Dict[str, Any] = {}
    for item in assignments:
        if "=" not in item:
            raise click.ClickException(f"Invalid assignment '{item}'. Use key=value syntax.")
        k, v = item.split("=", 1)
        params[k.strip()] = _parse_param_value(v.strip())

    resp = _req_ctx(
        ctx,
        f"/api/v1/apps/{instance_id}/plugins/{plugin_alias}/parameters",
        method="POST",
        data={"parameters": params},
    )
    if ctx.obj["JSON"]:
        _emit_json(resp)
        return
    console.print(
        f"[bold green]✔ Updated '{plugin_alias}' parameters:[/bold green] {resp['parameters']}"
    )


@app_group.command(name="toggle")
@click.argument("instance_id")
@click.argument("plugin_alias")
@click.option("--active/--bypass", default=True, help="Enable processing (--active) or bypass (--bypass)")
@click.pass_context
def app_toggle(ctx: click.Context, instance_id: str, plugin_alias: str, active: bool) -> None:
    """Toggle a plugin between active processing and bypass mode live."""
    resp = _req_ctx(
        ctx,
        f"/api/v1/apps/{instance_id}/plugins/{plugin_alias}/toggle",
        method="POST",
        data={"is_active": active},
    )
    if ctx.obj["JSON"]:
        _emit_json(resp)
        return
    console.print(
        f"[bold green]✔ Plugin '{plugin_alias}' is now {resp['state'].upper()}[/bold green]"
    )


@app_group.command(name="containers")
@click.pass_context
def app_containers(ctx: click.Context) -> None:
    """List runtime containers and their active multi-session counts."""
    rows = _req_ctx(ctx, "/api/v1/containers", method="GET")
    if ctx.obj["JSON"]:
        _emit_json(rows)
        return

    table = Table(title="Runtime Containers Pool", box=box.ROUNDED)
    table.add_column("Container ID", style="cyan")
    table.add_column("Plugin Key", style="magenta")
    table.add_column("Executor", style="white")
    table.add_column("Sessions", style="yellow")
    table.add_column("Status", style="green")
    for r in rows:
        table.add_row(
            r["container_id"],
            r["plugin_key"],
            r["executor"],
            f"{r['active_sessions']}/{r['max_sessions']}",
            r["status"],
        )
    console.print(table)


@app_group.command(name="stop")
@click.argument("instance_id")
@click.pass_context
def app_stop(ctx: click.Context, instance_id: str) -> None:
    """Stop an App instance and release its compute resources."""
    resp = _req_ctx(ctx, f"/api/v1/apps/{instance_id}/stop", method="POST")
    if ctx.obj["JSON"]:
        _emit_json(resp)
        return
    console.print(f"[bold yellow]✔ {resp['message']}[/bold yellow]")


@app_group.command(name="delete")
@click.argument("instance_id")
@click.pass_context
def app_delete(ctx: click.Context, instance_id: str) -> None:
    """Delete an App instance record and release all temporary resources."""
    resp = _req_ctx(ctx, f"/api/v1/apps/{instance_id}", method="DELETE")
    if ctx.obj["JSON"]:
        _emit_json(resp)
        return
    console.print(f"[bold red]✔ {resp['message']}[/bold red]")


@app_group.command(name="grant")
@click.argument("instance_id")
@click.argument("user_id")
@click.argument("permission", type=click.Choice(["viewer", "operator", "admin"]))
@click.pass_context
def app_grant(ctx: click.Context, instance_id: str, user_id: str, permission: str) -> None:
    """Grant viewer/operator/admin ACL permission on an App instance."""
    resp = _req_ctx(
        ctx,
        f"/api/v1/apps/{instance_id}/acl",
        method="POST",
        data={"user_id": user_id, "permission": permission},
    )
    if ctx.obj["JSON"]:
        _emit_json(resp)
        return
    console.print(f"[bold green]✔ Granted '{permission}' to '{user_id}' on '{instance_id}'[/bold green]")


# ===========================================================================
# USER Subcommands
# ===========================================================================

@cli.group(name="user")
def user_group() -> None:
    """Manage controller users and API tokens."""


@user_group.command(name="create")
@click.argument("username")
@click.option("--role", default="user", type=click.Choice(["user", "admin"]), help="User role")
@click.pass_context
def user_create(ctx: click.Context, username: str, role: str) -> None:
    """Create a controller user and mint an API bearer token."""
    resp = _req_ctx(ctx, "/api/v1/users", method="POST", data={"username": username, "role": role})
    if ctx.obj["JSON"]:
        _emit_json(resp)
        return
    console.print(Panel(
        f"[bold green]✔ Created User '{resp['username']}'[/bold green]\n\n"
        f"  [bold]User ID:[/bold] {resp['user_id']}\n"
        f"  [bold]Role:[/bold]    {resp['role']}\n"
        f"  [bold]Token:[/bold]   [cyan]{resp['token']}[/cyan]",
        title="Controller User",
        border_style="green",
    ))


@user_group.command(name="list")
@click.pass_context
def user_list(ctx: click.Context) -> None:
    """List registered controller users."""
    users = _req_ctx(ctx, "/api/v1/users", method="GET")
    if ctx.obj["JSON"]:
        _emit_json(users)
        return
    table = Table(title="Controller Users", box=box.ROUNDED)
    table.add_column("User ID", style="cyan")
    table.add_column("Username", style="magenta")
    table.add_column("Role", style="yellow")
    table.add_column("Created", style="white")
    for u in users:
        table.add_row(u["user_id"], u["username"], u["role"], u["created_at"])
    console.print(table)


if __name__ == "__main__":
    cli()
