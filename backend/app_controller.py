"""
App Controller implementation for Corelink Plugin Framework (v1alpha1).
Handles:
- Plugin registry
- AppTemplate validation and planning
- Instance lifecycle (run, status, logs, stop, delete)
- Reconciles desired vs observed state
"""

from __future__ import annotations

import datetime
import json
import os
import uuid
from typing import Any, Dict, List, Optional, Tuple
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from app_schemas import (
    AppBindings,
    AppInstanceStatus,
    AppPlanResult,
    AppTemplate,
    PluginManifest,
)
from corelink_admin import AdminClient, AdminConfig, AdminError
from executors import ContainerSpec, get_executor

router = APIRouter(prefix="/api/v1", tags=["App Controller"])

# ---------------------------------------------------------------------------
# Runtime launch contract (v0)
#
# Source of truth: corelink-plugins docs/runtime-cli-contract.md (2026-10-26),
# as read by examples/numeric_scale/corelink_plugin.py. The plugin runtime
# reads exactly these settings; the controller must not invent other names.
#
# v0 covers plugins with exactly one input and one output. Input stream IDs
# must be the actual Corelink sender ID, never a guessed name. Output stream
# IDs are assigned by the server and reported in the runtime's `ready` event.
# ---------------------------------------------------------------------------

# Corelink endpoint settings the controller passes through from its own env.
_CONTROLLER_CORELINK_SETTINGS = ("CORELINK_HOST", "CORELINK_PORT", "CORELINK_CA_FILE")

# Settings the runtime refuses to start without.
_REQUIRED_LAUNCH_SETTINGS = (
    "CORELINK_HOST",
    "CORELINK_PORT",
    "CORELINK_APP_TOKEN",
    "CORELINK_INPUT_WORKSPACE",
    "CORELINK_INPUT_STREAM_ID",
    "CORELINK_OUTPUT_WORKSPACE",
)

# Never returned in status responses or logs.
_SECRET_LAUNCH_SETTINGS = ("CORELINK_APP_TOKEN",)

# Optional settings that tag the runtime's status reports (proposed, spec §4.2).
_IDENTITY_LAUNCH_SETTINGS = ("CORELINK_INSTANCE_ID", "CORELINK_NODE_ID", "CORELINK_GENERATION")

# Plugin parameters become CORELINK_<NAME>; these names are reserved. The
# CORELINK_ADMIN_* settings belong to the controller and never reach a runtime.
_RESERVED_PARAMETER_NAMES = {
    name[len("CORELINK_"):]
    for name in _REQUIRED_LAUNCH_SETTINGS + _CONTROLLER_CORELINK_SETTINGS
    + _IDENTITY_LAUNCH_SETTINGS
}


def build_launch_env(
    alias: str,
    plugin: Dict[str, Any],
    connections: List[Dict[str, Any]],
    streams_by_port: Dict[str, Any],
    output_workspace: str,
) -> Tuple[Dict[str, str], List[str]]:
    """Build one plugin's launch settings per the v0 runtime contract.

    Returns (env, missing_required_settings).
    """
    env: Dict[str, str] = {}
    for name, value in plugin["parameters"].items():
        env[f"CORELINK_{str(name).upper()}"] = str(value)

    for name in _CONTROLLER_CORELINK_SETTINGS:
        value = os.environ.get(name)
        if value:
            env[name] = value

    # CORELINK_APP_TOKEN is deliberately not set: per-instance app-token
    # provisioning (and its grants) is not implemented yet.

    for conn in connections:
        if conn["to"].startswith(f"{alias}."):
            source = streams_by_port.get(conn["from"])
            if source is not None and source.get("streamId") is not None:
                env["CORELINK_INPUT_WORKSPACE"] = str(source["workspace"])
                env["CORELINK_INPUT_STREAM_ID"] = str(source["streamId"])

    env["CORELINK_OUTPUT_WORKSPACE"] = output_workspace

    missing = [name for name in _REQUIRED_LAUNCH_SETTINGS if name not in env]
    return env, missing


def _redact_launch_env(env: Dict[str, str]) -> Dict[str, str]:
    return {k: ("<redacted>" if k in _SECRET_LAUNCH_SETTINGS else v) for k, v in env.items()}

# In-memory Plugin Registry: (name, version) -> PluginManifest
_plugin_registry: Dict[str, PluginManifest] = {}

# Active App Instances: instance_id -> AppInstanceStatus
_app_instances: Dict[str, Dict[str, Any]] = {}


def _register_builtin_fixtures():
    """Register sample plugins for development/testing."""
    sample_numeric = PluginManifest(
        name="numeric-scale",
        version="1.0.0",
        image="registry.example.org/corelink/numeric-scale:1.0.0",
        inputs={
            "reading": {
                "schema": "corelink.example.numeric-reading/1",
                "encoding": "application/json",
                "required": True,
            }
        },
        outputs={
            "scaled": {
                "schema": "corelink.example.numeric-reading/1",
                "encoding": "application/json",
                "required": False,
            }
        },
        parameters={"factor": 2},
        resources={"cpu": 1.0, "memoryMiB": 256, "gpuCount": 0},
    )
    _plugin_registry["numeric-scale@1.0.0"] = sample_numeric

    sample_caesar = PluginManifest(
        name="caesar-cipher",
        version="1.0.0",
        image="plugins/caesar_cipher:latest",
        inputs={
            "text": {
                "schema": "corelink.text/v1",
                "encoding": "text/plain",
                "required": True,
            }
        },
        outputs={
            "transformed": {
                "schema": "corelink.text/v1",
                "encoding": "text/plain",
                "required": False,
            }
        },
        parameters={"shift": 5},
        resources={"cpu": 0.5, "memoryMiB": 128, "gpuCount": 0},
    )
    _plugin_registry["caesar-cipher@1.0.0"] = sample_caesar


_register_builtin_fixtures()


# ---------------------------------------------------------------------------
# Plugin Registry Endpoints
# ---------------------------------------------------------------------------

@router.post("/plugins/register")
async def register_plugin(manifest: PluginManifest):
    key = f"{manifest.name}@{manifest.version}"
    if key in _plugin_registry:
        existing = _plugin_registry[key]
        if existing.model_dump() != manifest.model_dump():
            raise HTTPException(
                status_code=409,
                detail=f"Plugin '{key}' is already registered with different configuration. Updates must produce a new version."
            )
    _plugin_registry[key] = manifest
    return {
        "message": f"Plugin '{key}' registered successfully",
        "key": key,
        "image": manifest.image,
    }


@router.get("/plugins")
async def list_plugins():
    return [
        {
            "key": key,
            "name": p.name,
            "version": p.version,
            "image": p.image,
            "inputs": list(p.inputs.keys()),
            "outputs": list(p.outputs.keys()),
            "parameters": p.parameters,
            "resources": p.resources.model_dump(),
        }
        for key, p in _plugin_registry.items()
    ]


# ---------------------------------------------------------------------------
# App Planning & Validation Endpoints
# ---------------------------------------------------------------------------

class PlanRequest(BaseModel):
    template: AppTemplate
    bindings: Optional[AppBindings] = None


@router.post("/apps/plan")
async def plan_app(payload: PlanRequest) -> AppPlanResult:
    tmpl = payload.template
    resolved_plugins: Dict[str, Any] = {}
    errors: List[str] = []
    warnings: List[str] = []

    total_cpu = 0.0
    total_mem = 0

    # 1. Resolve each plugin in template
    for alias, pref in tmpl.plugins.items():
        if pref.plugin not in _plugin_registry:
            errors.append(f"Plugin '{pref.plugin}' referenced by alias '{alias}' is not registered in the catalog.")
            continue
        p = _plugin_registry[pref.plugin]
        resolved_plugins[alias] = {
            "plugin_key": pref.plugin,
            "image": p.image,
            "inputs": {k: v.model_dump(by_alias=True) for k, v in p.inputs.items()},
            "outputs": {k: v.model_dump(by_alias=True) for k, v in p.outputs.items()},
            "parameters": {**p.parameters, **pref.parameters},
            "resources": p.resources.model_dump(),
        }
        total_cpu += p.resources.cpu
        total_mem += p.resources.memoryMiB

        # Runtime launch contract v0: exactly one input and one output.
        if len(p.inputs) != 1 or len(p.outputs) != 1:
            errors.append(
                f"Plugin '{alias}' has {len(p.inputs)} input(s) and {len(p.outputs)} output(s); "
                "runtime launch contract v0 supports exactly one input and one output."
            )
        reserved = sorted(
            name for name in resolved_plugins[alias]["parameters"]
            if str(name).upper() in _RESERVED_PARAMETER_NAMES
        )
        if reserved:
            errors.append(
                f"Plugin '{alias}' parameter(s) {reserved} collide with reserved runtime launch settings."
            )

    # 2. Validate connections & schema compatibility
    resolved_conns: List[Dict[str, Any]] = []
    for conn in tmpl.connections:
        from_parts = conn.from_port.split(".", 1)
        to_parts = conn.to_port.split(".", 1)

        if len(from_parts) != 2 or len(to_parts) != 2:
            errors.append(f"Invalid connection format '{conn.from_port}' -> '{conn.to_port}'. Must be <node>.<port>")
            continue

        src_node, src_port = from_parts
        dst_node, dst_port = to_parts

        # Source schema lookup
        src_schema = None
        src_encoding = None
        if src_node == "inputs":
            if src_port not in tmpl.inputs:
                errors.append(f"External input '{src_port}' not declared in template inputs.")
            else:
                src_schema = tmpl.inputs[src_port].schema_id
                src_encoding = tmpl.inputs[src_port].encoding
        elif src_node in resolved_plugins:
            plugin_outputs = resolved_plugins[src_node]["outputs"]
            if src_port not in plugin_outputs:
                errors.append(f"Port '{src_port}' not found on plugin output '{src_node}'.")
            else:
                src_schema = plugin_outputs[src_port]["schema"]
                src_encoding = plugin_outputs[src_port]["encoding"]
        else:
            errors.append(f"Unknown source node '{src_node}'.")

        # Destination schema lookup
        dst_schema = None
        dst_encoding = None
        if dst_node in resolved_plugins:
            plugin_inputs = resolved_plugins[dst_node]["inputs"]
            if dst_port not in plugin_inputs:
                errors.append(f"Port '{dst_port}' not found on plugin input '{dst_node}'.")
            else:
                dst_schema = plugin_inputs[dst_port]["schema"]
                dst_encoding = plugin_inputs[dst_port]["encoding"]
        else:
            errors.append(f"Unknown destination node '{dst_node}'.")

        # Check contract match
        if src_schema and dst_schema:
            if src_schema != dst_schema:
                errors.append(f"Schema mismatch on {conn.from_port} ({src_schema}) -> {conn.to_port} ({dst_schema})")
            if src_encoding != dst_encoding:
                warnings.append(f"Encoding mismatch on {conn.from_port} ({src_encoding}) -> {conn.to_port} ({dst_encoding})")

        if src_node in resolved_plugins and dst_node in resolved_plugins:
            warnings.append(
                f"{conn.from_port} -> {conn.to_port}: the upstream sender ID is only known after "
                f"'{src_node}' reports ready, and ready-gated launch ordering is not implemented, "
                f"so '{dst_node}' cannot be launched yet."
            )

        resolved_conns.append({
            "from": conn.from_port,
            "to": conn.to_port,
            "schema": src_schema or dst_schema,
            "encoding": src_encoding or dst_encoding,
        })

    # 3. Check bindings if provided
    if payload.bindings:
        for inp_name, binding in payload.bindings.inputs.items():
            if inp_name not in tmpl.inputs:
                warnings.append(f"Binding provided for '{inp_name}' which is not an input port in '{tmpl.name}'.")

    status = "failed_validation" if errors else "ready_to_deploy"

    return AppPlanResult(
        template_name=tmpl.name,
        template_version=tmpl.version,
        resolved_plugins=resolved_plugins,
        resolved_connections=resolved_conns,
        total_resources={"cpu": total_cpu, "memoryMiB": total_mem},
        status=status,
        warnings=warnings,
        errors=errors,
    )


# ---------------------------------------------------------------------------
# App Execution Endpoints
#
# Lifecycle (spec §4.2–4.3, §6):
#   run    -> plan; create the instance's output workspace and one scoped app
#             token per plugin through the Corelink Admin API (when configured);
#             launch containers with CORELINK_* settings. Any failure rolls back
#             everything created so far.
#   status -> built from the runtime's own JSON status reports (container logs):
#             real output stream IDs from `registered`, readiness from `ready`.
#   stop   -> SIGTERM with a grace period (the runtime drains), read the final
#             report, remove the container, revoke tokens, delete the workspace.
# ---------------------------------------------------------------------------

# Where the controller's CA bundle is mounted inside plugin containers.
RUNTIME_CA_PATH = "/run/corelink/ca.pem"
# Seconds a plugin gets to drain after SIGTERM before it is killed.
STOP_GRACE_SECONDS = 10
# Every launch is generation 1 until controller-owned restarts exist.
GENERATION = 1

# instance_id -> {alias: app token}. Never part of any API response.
_instance_secrets: Dict[str, Dict[str, str]] = {}

_RUNTIME_STATE_TO_PLUGIN_STATUS = {
    "starting": "starting",
    "registered": "starting",
    "bound": "starting",
    "ready": "ready",
    "degraded": "degraded",
    "stopping": "stopping",
    "stopped": "stopped",
    "failed": "failed",
}


def _get_admin_client() -> Optional[AdminClient]:
    """Admin API client from CORELINK_ADMIN_URL/_SECRET/_OWNER, or None."""
    config = AdminConfig.from_env()
    return AdminClient(config) if config else None


def _executor_strategy(requested: str) -> str:
    return "local" if requested in ("docker", "local") else requested


def parse_runtime_reports(raw_logs: str) -> List[Dict[str, Any]]:
    """Runtime status reports from container output; other lines are skipped."""
    reports = []
    for line in (raw_logs or "").splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            item = json.loads(line)
        except ValueError:
            continue
        if isinstance(item, dict) and isinstance(item.get("state"), str):
            reports.append(item)
    return reports


def _apply_reports(record: Dict[str, Any], alias: str, reports: List[Dict[str, Any]]) -> None:
    """Fold one plugin's reports into the instance record."""
    plugin = record["plugins"][alias]
    runtime: Dict[str, Any] = plugin.setdefault("runtime", {})
    accepted = []
    for report in reports:
        # Reject reports that belong to another instance or an older generation.
        if report.get("instance_id") not in (None, record["instance_id"]):
            continue
        if report.get("generation") not in (None, plugin.get("generation")):
            continue
        accepted.append(report)
    for report in accepted:
        state = report["state"]
        if "counters" in report:
            runtime["counters"] = report["counters"]
            plugin["messages_in"] = report["counters"].get("accepted", plugin.get("messages_in", 0))
            plugin["messages_out"] = report["counters"].get("emitted", plugin.get("messages_out", 0))
        if state == "heartbeat":
            continue
        runtime["state"] = state
        runtime["seq"] = report.get("seq")
        if state == "registered":
            for port, binding in (report.get("outputs") or {}).items():
                stream = {"workspace": binding.get("workspace"), "streamId": binding.get("streamId")}
                record["streams"][f"{alias}.{port}"] = stream
                for output in record["outputs"].values():
                    if output.get("from") == f"{alias}.{port}":
                        output["streamId"] = stream["streamId"]
                        output["workspace"] = stream["workspace"]
        elif state == "bound":
            runtime["receiver_id"] = report.get("receiver_id")
        elif state == "failed":
            runtime["reason"] = report.get("reason")
            runtime["error_type"] = report.get("error_type")
        elif state == "stopped":
            runtime["discarded"] = report.get("discarded")
        if state in _RUNTIME_STATE_TO_PLUGIN_STATUS:
            plugin["status"] = _RUNTIME_STATE_TO_PLUGIN_STATUS[state]


def _roll_up_status(record: Dict[str, Any]) -> None:
    if record["status"] in ("stopping", "stopped", "cleanup_failed"):
        return
    statuses = [p["status"] for p in record["plugins"].values()]
    if not statuses:
        return
    if any(s == "failed" for s in statuses):
        record["status"] = "failed"
    elif all(s == "ready" for s in statuses):
        record["status"] = "ready"
    elif any(s == "degraded" for s in statuses):
        record["status"] = "degraded"
    elif record["status"] != "failed":
        record["status"] = "starting"


async def _refresh(record: Dict[str, Any]) -> None:
    """Update plugin and instance status from container state and reports."""
    if record["status"] == "stopped":
        return
    try:
        executor = get_executor(record["executor"])
    except Exception:
        return
    for alias, plugin in record["plugins"].items():
        container_id = plugin.get("container_id")
        if not container_id:
            continue
        raw = await executor.logs(container_id, tail=1000)
        _apply_reports(record, alias, parse_runtime_reports(raw))
        container = await executor.status(container_id)
        plugin["container_state"] = container.status
        if container.status in ("exited", "dead") and plugin["status"] not in ("stopped", "failed"):
            plugin["status"] = "failed"
            plugin.setdefault("runtime", {})["reason"] = "container exited without a stopped report"
    _roll_up_status(record)


async def _release(record: Dict[str, Any], admin: Optional[AdminClient]) -> List[str]:
    """Stop containers, revoke tokens, delete the owned workspace.

    Returns cleanup errors; empty means every owned resource is confirmed gone.
    Safe to call again: anything already released is skipped.
    """
    errors: List[str] = []
    try:
        executor = get_executor(record["executor"])
    except Exception as error:
        executor = None
        if record.get("containers"):
            errors.append(f"executor unavailable: {type(error).__name__}")

    if executor is not None:
        for alias, plugin in record["plugins"].items():
            container_id = plugin.get("container_id")
            if not container_id or plugin.get("container_removed"):
                continue
            await executor.stop(container_id, grace_seconds=STOP_GRACE_SECONDS, remove=False)
            _apply_reports(record, alias, parse_runtime_reports(
                await executor.logs(container_id, tail=1000)))
            if await executor.stop(container_id):
                plugin["container_removed"] = True
                if plugin["status"] not in ("stopped", "failed"):
                    plugin["status"] = "stopped"
            else:
                errors.append(f"container for '{alias}' was not removed")

    secrets = _instance_secrets.get(record["instance_id"], {})
    if secrets and admin is None:
        errors.append("Corelink Admin API not configured; plugin tokens not revoked")
    elif secrets:
        for alias in list(secrets):
            try:
                await admin.revoke_app_token(secrets[alias])
                del secrets[alias]
                record["provisioning"]["tokens_revoked"].append(alias)
            except AdminError as error:
                errors.append(f"token for '{alias}': {error}")

    workspace = record["provisioning"].get("workspace")
    if workspace and not record["provisioning"].get("workspace_deleted"):
        if admin is None:
            errors.append("Corelink Admin API not configured; workspace not deleted")
        else:
            try:
                await admin.delete_workspace(workspace)
                record["provisioning"]["workspace_deleted"] = True
            except AdminError as error:
                errors.append(f"workspace '{workspace}': {error}")

    if not secrets:
        _instance_secrets.pop(record["instance_id"], None)
    return errors


class RunRequest(BaseModel):
    template: AppTemplate
    bindings: Optional[AppBindings] = None
    executor: str = "docker"


@router.post("/apps/run")
async def run_app(payload: RunRequest):
    plan = await plan_app(PlanRequest(template=payload.template, bindings=payload.bindings))
    if plan.errors:
        raise HTTPException(status_code=400, detail={"message": "Validation failed", "errors": plan.errors})

    strategy = _executor_strategy(payload.executor)
    try:
        executor = get_executor(strategy)
    except Exception:
        raise HTTPException(status_code=400, detail=f"Unknown executor '{payload.executor}'")
    admin = _get_admin_client()

    instance_id = f"app-{uuid.uuid4().hex[:8]}"
    workspace_name = f"{payload.template.name}-{instance_id}"
    now_str = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

    streams_by_port: Dict[str, Any] = {}
    if payload.bindings:
        for port, b in payload.bindings.inputs.items():
            streams_by_port[f"inputs.{port}"] = {
                "workspace": b.workspace, "streamId": b.streamId, "direction": "in",
            }

    # The server assigns output stream IDs when each plugin creates its sender;
    # they arrive in the runtime's `registered` report.
    outputs_map: Dict[str, Any] = {}
    for out_name, out_ref in payload.template.outputs.items():
        streams_by_port[f"outputs.{out_name}"] = {
            "workspace": workspace_name, "streamId": None, "direction": "out",
        }
        outputs_map[out_name] = {
            "streamId": None, "workspace": workspace_name, "from": out_ref.from_port,
        }

    # 1. Resolve every plugin's launch settings before creating anything.
    launches: Dict[str, Dict[str, Any]] = {}
    plugins_status: Dict[str, Any] = {}
    for alias, p_info in plan.resolved_plugins.items():
        env_vars, missing = build_launch_env(
            alias, p_info, plan.resolved_connections, streams_by_port, workspace_name)
        env_vars.update({
            "CORELINK_INSTANCE_ID": instance_id,
            "CORELINK_NODE_ID": alias,
            "CORELINK_GENERATION": str(GENERATION),
        })
        if admin is not None:
            missing = [m for m in missing if m != "CORELINK_APP_TOKEN"]
        for out_port in p_info["outputs"]:
            streams_by_port[f"{alias}.{out_port}"] = {"workspace": workspace_name, "streamId": None}
        launches[alias] = {"env": env_vars, "info": p_info}
        plugins_status[alias] = {
            "image": p_info["image"],
            "status": "blocked" if missing else "pending",
            "container_id": None,
            "generation": GENERATION,
            "cpu": p_info["resources"]["cpu"],
            "memoryMiB": p_info["resources"]["memoryMiB"],
            "env": _redact_launch_env(env_vars),
            "missing_launch_settings": missing,
            "messages_in": 0,
            "messages_out": 0,
        }

    record = {
        "instance_id": instance_id,
        "template_name": payload.template.name,
        "template_version": payload.template.version,
        "status": "starting",
        "created_at": now_str,
        "executor": strategy,
        "workspace": workspace_name,
        "plugins": plugins_status,
        "streams": streams_by_port,
        "outputs": outputs_map,
        "containers": [],
        "provisioning": {"workspace": None, "workspace_deleted": False,
                         "apps": [], "tokens_revoked": []},
    }
    _app_instances[instance_id] = record

    blocked = sorted(a for a, p in plugins_status.items() if p["status"] == "blocked")
    if blocked:
        # The runtime exits nonzero without these settings; launch nothing.
        record["status"] = "failed"
        return {
            "message": (f"App instance '{instance_id}' not launched: plugin(s) {blocked} are "
                        "missing required runtime launch settings (see status)."),
            "instance_id": instance_id, "status": "failed",
            "workspace": workspace_name, "outputs": outputs_map, "containers": [],
        }

    # 2. Provision identities, then launch. Roll back on any failure.
    secrets: Dict[str, str] = {}
    _instance_secrets[instance_id] = secrets
    failure: Optional[str] = None
    try:
        if admin is not None:
            await admin.create_workspace(workspace_name)
            record["provisioning"]["workspace"] = workspace_name
        for alias, launch in launches.items():
            env_vars = launch["env"]
            if admin is not None:
                grants = list(dict.fromkeys(
                    w for w in (env_vars.get("CORELINK_INPUT_WORKSPACE"), workspace_name) if w))
                app_name = f"{instance_id}-{alias}-g{GENERATION}"
                secrets[alias] = await admin.create_app_token(
                    app_name, grants, description=f"plugin runtime {alias} of {instance_id}")
                record["provisioning"]["apps"].append(app_name)
                env_vars["CORELINK_APP_TOKEN"] = secrets[alias]
            volumes: Dict[str, str] = {}
            if strategy == "local" and env_vars.get("CORELINK_CA_FILE"):
                volumes[env_vars["CORELINK_CA_FILE"]] = RUNTIME_CA_PATH
                env_vars["CORELINK_CA_FILE"] = RUNTIME_CA_PATH
            plugins_status[alias]["env"] = _redact_launch_env(env_vars)

            spec = ContainerSpec(
                node_id=f"{instance_id[-6:]}-{alias[:5]}",
                image=launch["info"]["image"],
                env_vars=env_vars,
                cpu=launch["info"]["resources"]["cpu"],
                memory_mb=launch["info"]["resources"]["memoryMiB"],
                volumes=volumes,
            )
            c_status = await executor.start(spec)
            if not c_status.container_id:
                failure = f"plugin '{alias}' failed to launch: {c_status.error or c_status.status}"
                plugins_status[alias]["status"] = "failed"
                break
            plugins_status[alias]["container_id"] = c_status.container_id
            plugins_status[alias]["status"] = "starting"
            record["containers"].append(c_status.container_id)
    except AdminError as error:
        failure = str(error)

    if failure is not None:
        record["status"] = "failed"
        record["failure"] = failure
        record["cleanup_errors"] = await _release(record, admin)
        return {
            "message": f"App instance '{instance_id}' failed to launch: {failure}",
            "instance_id": instance_id, "status": "failed",
            "workspace": workspace_name, "outputs": outputs_map,
            "containers": record["containers"],
            "cleanup_errors": record["cleanup_errors"],
        }

    return {
        "message": f"App instance '{instance_id}' launched; waiting for plugin ready reports",
        "instance_id": instance_id,
        "status": record["status"],
        "workspace": workspace_name,
        "outputs": outputs_map,
        "containers": record["containers"],
    }


@router.get("/apps")
async def list_apps():
    return list(_app_instances.values())


@router.get("/apps/{instance_id}/status")
async def get_app_status(instance_id: str):
    if instance_id not in _app_instances:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    record = _app_instances[instance_id]
    await _refresh(record)
    return record


@router.get("/apps/{instance_id}/logs")
async def get_app_logs(instance_id: str, plugin: Optional[str] = None):
    if instance_id not in _app_instances:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    inst = _app_instances[instance_id]
    target_plugin = plugin or next(iter(inst["plugins"].keys()), "default")
    c_id = inst["plugins"].get(target_plugin, {}).get("container_id")

    logs_list: List[str] = []
    if c_id:
        try:
            raw_logs = await get_executor(inst["executor"]).logs(c_id, tail=200)
            logs_list = [line for line in raw_logs.splitlines() if line.strip()]
        except Exception:
            pass

    return {
        "instance_id": instance_id,
        "plugin": target_plugin,
        "container_id": c_id,
        "logs": logs_list,
    }


@router.post("/apps/{instance_id}/stop")
async def stop_app(instance_id: str):
    if instance_id not in _app_instances:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    inst = _app_instances[instance_id]
    if inst["status"] == "stopped":
        return {"message": f"Instance '{instance_id}' already stopped",
                "instance_id": instance_id, "status": "stopped", "cleanup_errors": []}

    inst["status"] = "stopping"
    errors = await _release(inst, _get_admin_client())
    inst["cleanup_errors"] = errors
    inst["status"] = "cleanup_failed" if errors else "stopped"
    return {
        "message": (f"Instance '{instance_id}' stopped; owned resources released" if not errors
                    else f"Instance '{instance_id}' stopped with cleanup errors; retry stop"),
        "instance_id": instance_id,
        "status": inst["status"],
        "cleanup_errors": errors,
        "plugins": {a: {"status": p["status"], "runtime": p.get("runtime", {})}
                    for a, p in inst["plugins"].items()},
    }


@router.delete("/apps/{instance_id}")
async def delete_app(instance_id: str):
    if instance_id not in _app_instances:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    result = await stop_app(instance_id)
    if result["cleanup_errors"]:
        raise HTTPException(status_code=409, detail={
            "message": "Owned resources could not all be released; instance kept for retry",
            "cleanup_errors": result["cleanup_errors"],
        })
    _app_instances.pop(instance_id, None)
    return {
        "message": f"Instance '{instance_id}' deleted and all owned resources released",
        "instance_id": instance_id,
    }
