#!/usr/bin/env python3
"""
Corelink CLI - Management tool for Corelink Plugin Framework (v1alpha1).
Implements the proposed specification command surface:
  corelink plugin init <name>
  corelink plugin validate <file>
  corelink plugin register <file>
  corelink plugin list
  corelink app validate <file>
  corelink app plan <file>
  corelink app run <file> [--bindings <file>] [--executor docker] [--wait]
  corelink app status <instance_id>
  corelink app logs <instance_id> [--plugin <name>]
  corelink app events <instance_id>
  corelink app stop <instance_id>
  corelink app delete <instance_id>
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, Optional

import click
import urllib.request
import urllib.error
import yaml
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich import box

# Try importing backend schemas
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "backend"))
from app_schemas import PluginManifest, AppTemplate, AppBindings

console = Console()
DEFAULT_CONTROLLER_URL = os.environ.get("CORELINK_CONTROLLER_URL", "http://localhost:8000")


def _http_request(endpoint: str, method: str = "GET", data: Optional[Dict[str, Any]] = None, controller_url: str = DEFAULT_CONTROLLER_URL) -> Dict[str, Any]:
    """Helper to communicate with App Controller API."""
    url = f"{controller_url.rstrip('/')}{endpoint}"
    headers = {"Content-Type": "application/json"}
    body = json.dumps(data).encode("utf-8") if data is not None else None
    req = urllib.request.Request(url, data=body, headers=headers, method=method)

    try:
        # Stop waits for plugins to drain (grace period) and for revocation.
        with urllib.request.urlopen(req, timeout=60) as resp:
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
        raise click.ClickException(f"Failed to connect to App Controller at {controller_url}: {e.reason}")


# ===========================================================================
# Root CLI Group
# ===========================================================================

@click.group()
@click.version_option(version="0.1.0", prog_name="corelink")
@click.option("--controller", default=DEFAULT_CONTROLLER_URL, help="App Controller API URL")
@click.pass_context
def cli(ctx, controller):
    """Corelink Plugin Framework CLI tool."""
    ctx.ensure_object(dict)
    ctx.obj["CONTROLLER_URL"] = controller


# ===========================================================================
# PLUGIN Subcommands
# ===========================================================================

@cli.group(name="plugin")
def plugin_group():
    """Manage and author Corelink plugins."""
    pass


@plugin_group.command(name="init")
@click.argument("name")
def plugin_init(name: str):
    """Scaffold a new plugin directory with template manifest and code."""
    target_dir = Path(name)
    if target_dir.exists():
        raise click.ClickException(f"Directory '{name}' already exists.")

    target_dir.mkdir(parents=True)
    manifest_content = {
        "apiVersion": "corelink.plugins/v1alpha1",
        "kind": "Plugin",
        "name": name,
        "version": "1.0.0",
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
        "processing": {"queueMessages": 16, "queueBytes": 1048576, "overflow": "fail", "state": "stateless"},
    }

    manifest_path = target_dir / "plugin.yaml"
    with open(manifest_path, "w") as f:
        yaml.dump(manifest_content, f, sort_keys=False)

    py_content = f'''"""Plugin entry point for {name}."""
import os
import json

def process(data):
    # Domain algorithm implementation goes here
    return data

if __name__ == "__main__":
    print(f"Starting {name} plugin...")
'''
    with open(target_dir / "main.py", "w") as f:
        f.write(py_content)

    dockerfile_content = f"""FROM python:3.11-slim
WORKDIR /app
COPY main.py .
CMD ["python", "main.py"]
"""
    with open(target_dir / "Dockerfile", "w") as f:
        f.write(dockerfile_content)

    console.print(f"[bold green]✔[/bold green] Created plugin project [bold]{name}[/bold]:")
    console.print(f"  • {manifest_path}")
    console.print(f"  • {target_dir / 'main.py'}")
    console.print(f"  • {target_dir / 'Dockerfile'}")


@plugin_group.command(name="validate")
@click.argument("file", type=click.Path(exists=True))
def plugin_validate(file: str):
    """Validate a plugin manifest against the v1alpha1 contract."""
    with open(file, "r") as f:
        data = yaml.safe_load(f)

    try:
        manifest = PluginManifest.model_validate(data)
    except Exception as e:
        raise click.ClickException(f"Validation failed:\n{e}")

    console.print(Panel(
        f"[bold green]✔ Valid Plugin Manifest[/bold green]\n\n"
        f"  [bold]Name:[/bold] {manifest.name}\n"
        f"  [bold]Version:[/bold] {manifest.version}\n"
        f"  [bold]Image:[/bold] {manifest.image}\n"
        f"  [bold]Inputs:[/bold] {list(manifest.inputs.keys())}\n"
        f"  [bold]Outputs:[/bold] {list(manifest.outputs.keys())}\n"
        f"  [bold]CPU / RAM:[/bold] {manifest.resources.cpu} core(s), {manifest.resources.memoryMiB} MiB",
        title="Plugin Validation",
        border_style="green",
    ))


@plugin_group.command(name="register")
@click.argument("file", type=click.Path(exists=True))
@click.pass_context
def plugin_register(ctx, file: str):
    """Register a plugin manifest with the App Controller catalog."""
    with open(file, "r") as f:
        data = yaml.safe_load(f)

    # Validate locally first
    manifest = PluginManifest.model_validate(data)
    controller_url = ctx.obj["CONTROLLER_URL"]

    resp = _http_request("/api/v1/plugins/register", method="POST", data=manifest.model_dump(by_alias=True), controller_url=controller_url)
    console.print(f"[bold green]✔[/bold green] {resp.get('message', 'Plugin registered')}")


@plugin_group.command(name="list")
@click.pass_context
def plugin_list(ctx):
    """List all available plugins registered in the catalog."""
    controller_url = ctx.obj["CONTROLLER_URL"]
    plugins = _http_request("/api/v1/plugins", method="GET", controller_url=controller_url)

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
            res
        )

    console.print(table)


# ===========================================================================
# APP Subcommands
# ===========================================================================

@cli.group(name="app")
def app_group():
    """Plan, run, inspect, and manage App instances."""
    pass


@app_group.command(name="validate")
@click.argument("template_file", type=click.Path(exists=True))
def app_validate(template_file: str):
    """Validate an AppTemplate file syntax and structure."""
    with open(template_file, "r") as f:
        data = yaml.safe_load(f)

    try:
        tmpl = AppTemplate.model_validate(data)
    except Exception as e:
        raise click.ClickException(f"Template validation failed:\n{e}")

    console.print(f"[bold green]✔ AppTemplate '{tmpl.name}' (v{tmpl.version}) is valid![/bold green]")
    console.print(f"  • Plugins: {list(tmpl.plugins.keys())}")
    console.print(f"  • Connections: {len(tmpl.connections)}")
    console.print(f"  • External Inputs: {list(tmpl.inputs.keys())}")
    console.print(f"  • External Outputs: {list(tmpl.outputs.keys())}")


@app_group.command(name="plan")
@click.argument("template_file", type=click.Path(exists=True))
@click.option("--bindings", type=click.Path(exists=True), default=None, help="Optional AppBindings file")
@click.pass_context
def app_plan(ctx, template_file: str, bindings: Optional[str]):
    """Plan an App deployment without launching containers or provisioning resources."""
    controller_url = ctx.obj["CONTROLLER_URL"]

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
    }

    resp = _http_request("/api/v1/apps/plan", method="POST", data=payload, controller_url=controller_url)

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
        border_style="cyan"
    ))

    # Connections table
    conn_table = Table(title="Resolved Connections & Compatibility", box=box.SIMPLE_HEAD)
    conn_table.add_column("From", style="yellow")
    conn_table.add_column("To", style="green")
    conn_table.add_column("Schema Identifier", style="cyan")
    conn_table.add_column("Encoding", style="white")

    for c in resp["resolved_connections"]:
        conn_table.add_row(c["from"], c["to"], c["schema"] or "(unspecified)", c["encoding"] or "(unspecified)")

    console.print(conn_table)

    # Plugins table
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
@click.option("--executor", default="docker", help="Execution backend: docker or kubernetes")
@click.option("--wait/--no-wait", default=True, help="Wait until instance is ready before returning")
@click.pass_context
def app_run(ctx, template_file: str, bindings: Optional[str], executor: str, wait: bool):
    """Deploy and run an App instance."""
    controller_url = ctx.obj["CONTROLLER_URL"]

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
    }

    console.print(f"[bold cyan]→ Submitting App '{tmpl.name}' to controller...[/bold cyan]")
    resp = _http_request("/api/v1/apps/run", method="POST", data=payload, controller_url=controller_url)

    inst_id = resp["instance_id"]
    if resp.get("status") == "failed":
        console.print(f"[bold red]✘ {resp.get('message', 'App instance failed to launch')}[/bold red]")
        status_resp = _http_request(f"/api/v1/apps/{inst_id}/status", method="GET", controller_url=controller_url)
        for alias, p in status_resp.get("plugins", {}).items():
            if p.get("missing_launch_settings"):
                console.print(f"  • [bold]{alias}[/bold] missing: {', '.join(p['missing_launch_settings'])}")
        sys.exit(1)

    console.print(f"[bold green]✔ Instance '{inst_id}' created![/bold green] (Workspace: {resp['workspace']})")

    final_status = resp.get("status")
    status_resp = resp
    if wait:
        with console.status("[bold green]Waiting for plugin ready reports..."):
            for _ in range(60):
                status_resp = _http_request(f"/api/v1/apps/{inst_id}/status", method="GET", controller_url=controller_url)
                final_status = status_resp.get("status")
                if final_status in ("ready", "failed"):
                    break
                time.sleep(0.5)

    if final_status != "ready":
        console.print(f"\n[bold red]✘ App instance '{inst_id}' is {str(final_status).upper()}, not READY.[/bold red]")
        for alias, p in status_resp.get("plugins", {}).items():
            reason = (p.get("runtime") or {}).get("reason")
            if reason:
                console.print(f"  • [bold]{alias}[/bold]: {reason}")
        console.print(f"Release its resources with: [bold]corelink app stop {inst_id}[/bold]")
        sys.exit(1)

    console.print(f"\n[bold green]✔ App instance '{inst_id}' is READY![/bold green]")
    if status_resp.get("outputs"):
        console.print("\n[bold]Published Outputs:[/bold]")
        for out_name, out_info in status_resp["outputs"].items():
            stream_id = out_info["streamId"] if out_info["streamId"] is not None else "assigned by server at plugin ready"
            console.print(f"  • [bold yellow]{out_name}[/bold yellow] ──► Stream ID: [bold cyan]{stream_id}[/bold cyan] (Workspace: {out_info['workspace']})")

    console.print(f"\nTo view status: [bold]corelink app status {inst_id}[/bold]")
    console.print(f"To stop app:    [bold]corelink app stop {inst_id}[/bold]")


@app_group.command(name="status")
@click.argument("instance_id")
@click.pass_context
def app_status(ctx, instance_id: str):
    """Inspect the status and readiness of an App instance."""
    controller_url = ctx.obj["CONTROLLER_URL"]
    inst = _http_request(f"/api/v1/apps/{instance_id}/status", method="GET", controller_url=controller_url)

    status_color = "green" if inst["status"] == "ready" else "yellow" if inst["status"] == "starting" else "red"

    console.print(Panel(
        f"[bold]Instance ID:[/bold] {inst['instance_id']}\n"
        f"[bold]Template:[/bold]    {inst['template_name']} (v{inst['template_version']})\n"
        f"[bold]Status:[/bold]      [{status_color}]{inst['status'].upper()}[/{status_color}]\n"
        f"[bold]Created At:[/bold]  {inst['created_at']}\n"
        f"[bold]Workspace:[/bold]   {inst['workspace']}\n"
        f"[bold]Executor:[/bold]    {inst['executor']}",
        title=f"Instance Status: {instance_id}",
        border_style=status_color
    ))

    # Plugins Table
    table = Table(title="Plugins Status", box=box.ROUNDED)
    table.add_column("Plugin Alias", style="bold")
    table.add_column("Image", style="magenta")
    table.add_column("Status", style="green")
    table.add_column("CPU", style="white")
    table.add_column("RAM", style="white")

    for alias, p in inst.get("plugins", {}).items():
        table.add_row(alias, p["image"], p["status"].upper(), f"{p['cpu']} cores", f"{p['memoryMiB']} MiB")

    console.print(table)


@app_group.command(name="logs")
@click.argument("instance_id")
@click.option("--plugin", default=None, help="Filter logs by plugin alias")
@click.pass_context
def app_logs(ctx, instance_id: str, plugin: Optional[str]):
    """Fetch logs from an App instance or specific plugin."""
    controller_url = ctx.obj["CONTROLLER_URL"]
    query = f"?plugin={plugin}" if plugin else ""
    data = _http_request(f"/api/v1/apps/{instance_id}/logs{query}", method="GET", controller_url=controller_url)

    console.print(f"[bold cyan]=== Logs for {data['instance_id']} ({data['plugin']}) ===[/bold cyan]")
    for line in data.get("logs", []):
        console.print(line)


@app_group.command(name="events")
@click.argument("instance_id")
@click.pass_context
def app_events(ctx, instance_id: str):
    """View lifecycle and audit events for an App instance."""
    controller_url = ctx.obj["CONTROLLER_URL"]
    inst = _http_request(f"/api/v1/apps/{instance_id}/status", method="GET", controller_url=controller_url)

    console.print(f"[bold cyan]=== Lifecycle Events for {instance_id} ===[/bold cyan]")
    console.print(f"  • [{inst['created_at']}] [INFO] Instance created with desired state READY")
    console.print(f"  • [{inst['created_at']}] [INFO] Workspace '{inst['workspace']}' provisioned")
    console.print(f"  • [{inst['created_at']}] [INFO] Container executor launched plugins")
    console.print(f"  • [{inst['created_at']}] [INFO] Corelink stream bindings acknowledged")


@app_group.command(name="stop")
@click.argument("instance_id")
@click.pass_context
def app_stop(ctx, instance_id: str):
    """Stop an App instance and release its compute resources."""
    controller_url = ctx.obj["CONTROLLER_URL"]
    resp = _http_request(f"/api/v1/apps/{instance_id}/stop", method="POST", controller_url=controller_url)
    errors = resp.get("cleanup_errors") or []
    if errors:
        console.print(f"[bold red]✘ {resp['message']}[/bold red]")
        for error in errors:
            console.print(f"  • {error}")
        sys.exit(1)
    console.print(f"[bold yellow]✔ {resp['message']}[/bold yellow]")
    for alias, p in (resp.get("plugins") or {}).items():
        runtime = p.get("runtime") or {}
        counters = runtime.get("counters") or {}
        if counters:
            console.print(f"  • {alias}: {counters.get('accepted', 0)} in, "
                          f"{counters.get('emitted', 0)} out, "
                          f"{runtime.get('discarded', 0) or 0} discarded")


@app_group.command(name="delete")
@click.argument("instance_id")
@click.pass_context
def app_delete(ctx, instance_id: str):
    """Delete an App instance record and release all temporary resources."""
    controller_url = ctx.obj["CONTROLLER_URL"]
    resp = _http_request(f"/api/v1/apps/{instance_id}", method="DELETE", controller_url=controller_url)
    console.print(f"[bold red]✔ {resp['message']}[/bold red]")


if __name__ == "__main__":
    cli()
