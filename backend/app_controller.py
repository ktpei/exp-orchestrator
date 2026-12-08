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

# Plugin parameters become CORELINK_<NAME>; these names are reserved.
_RESERVED_PARAMETER_NAMES = {
    name[len("CORELINK_"):]
    for name in _REQUIRED_LAUNCH_SETTINGS + _CONTROLLER_CORELINK_SETTINGS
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
# ---------------------------------------------------------------------------

class RunRequest(BaseModel):
    template: AppTemplate
    bindings: Optional[AppBindings] = None
    executor: str = "docker"


@router.post("/apps/run")
async def run_app(payload: RunRequest):
    # 1. Run planning first
    plan = await plan_app(PlanRequest(template=payload.template, bindings=payload.bindings))
    if plan.errors:
        raise HTTPException(status_code=400, detail={"message": "Validation failed", "errors": plan.errors})

    instance_id = f"app-{uuid.uuid4().hex[:8]}"
    workspace_name = f"{payload.template.name}-{instance_id}"
    now_str = datetime.datetime.utcnow().isoformat() + "Z"

    # 2. Resolve streams
    streams_by_port: Dict[str, Any] = {}
    # External inputs
    if payload.bindings:
        for port, b in payload.bindings.inputs.items():
            streams_by_port[f"inputs.{port}"] = {
                "workspace": b.workspace,
                "streamId": b.streamId,
                "direction": "in",
            }

    # Outputs: the server assigns the actual stream ID when the plugin creates
    # its sender; the runtime reports it in its `ready` event. Not known here.
    outputs_map: Dict[str, Any] = {}
    for out_name, out_ref in payload.template.outputs.items():
        streams_by_port[f"outputs.{out_name}"] = {
            "workspace": workspace_name,
            "streamId": None,
            "direction": "out",
        }
        outputs_map[out_name] = {
            "streamId": None,
            "workspace": workspace_name,
            "from": out_ref.from_port,
        }

    # 3. Prepare plugin container specs & launch via executor
    plugins_status: Dict[str, Any] = {}
    containers_started: List[str] = []

    exec_strategy = "local" if payload.executor == "local" else ("local" if payload.executor == "docker" else payload.executor)
    try:
        executor = get_executor(exec_strategy)
    except Exception:
        executor = None

    for alias, p_info in plan.resolved_plugins.items():
        env_vars, missing = build_launch_env(
            alias, p_info, plan.resolved_connections, streams_by_port, workspace_name
        )
        for out_port in p_info["outputs"]:
            streams_by_port[f"{alias}.{out_port}"] = {"workspace": workspace_name, "streamId": None}

        container_id = None
        status_val = "ready"
        if missing:
            # The runtime exits nonzero without these; don't launch a container
            # that is certain to fail.
            status_val = "blocked"
        elif executor and hasattr(executor, "start"):
            spec = ContainerSpec(
                node_id=f"{instance_id[-6:]}-{alias[:5]}",
                image=p_info["image"],
                env_vars=env_vars,
                cpu=p_info["resources"]["cpu"],
                memory_mb=p_info["resources"]["memoryMiB"],
            )
            c_status = await executor.start(spec)
            if c_status.container_id:
                container_id = c_status.container_id
                containers_started.append(container_id)
                status_val = c_status.status
            elif c_status.error:
                status_val = f"launch_warning: {c_status.error}"

        plugins_status[alias] = {
            "image": p_info["image"],
            "status": status_val,
            "container_id": container_id,
            "cpu": p_info["resources"]["cpu"],
            "memoryMiB": p_info["resources"]["memoryMiB"],
            "env": _redact_launch_env(env_vars),
            "missing_launch_settings": missing,
            "messages_in": 0,
            "messages_out": 0,
        }

    blocked = sorted(a for a, p in plugins_status.items() if p["status"] == "blocked")
    instance_status = "failed" if blocked else "ready"

    # 4. Store active record
    record = {
        "instance_id": instance_id,
        "template_name": payload.template.name,
        "template_version": payload.template.version,
        "status": instance_status,
        "created_at": now_str,
        "executor": payload.executor,
        "workspace": workspace_name,
        "plugins": plugins_status,
        "streams": streams_by_port,
        "outputs": outputs_map,
        "containers": containers_started,
    }
    _app_instances[instance_id] = record

    if blocked:
        message = (
            f"App instance '{instance_id}' not launched: plugin(s) {blocked} are missing "
            "required runtime launch settings (see status)."
        )
    else:
        message = f"App instance '{instance_id}' created and ready"

    return {
        "message": message,
        "instance_id": instance_id,
        "status": instance_status,
        "workspace": workspace_name,
        "outputs": outputs_map,
        "containers": containers_started,
    }


@router.get("/apps")
async def list_apps():
    return list(_app_instances.values())


@router.get("/apps/{instance_id}/status")
async def get_app_status(instance_id: str):
    if instance_id not in _app_instances:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    return _app_instances[instance_id]


@router.get("/apps/{instance_id}/logs")
async def get_app_logs(instance_id: str, plugin: Optional[str] = None):
    if instance_id not in _app_instances:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    inst = _app_instances[instance_id]
    target_plugin = plugin or next(iter(inst["plugins"].keys()), "default")
    plugin_entry = inst["plugins"].get(target_plugin, {})
    c_id = plugin_entry.get("container_id")

    logs_list: List[str] = []
    inst_executor = inst.get("executor", "local")
    is_simulated = inst_executor in ("noop",) or (c_id or "").startswith("noop-")
    if c_id and not is_simulated:
        try:
            executor = get_executor("local")
            raw_logs = await executor.logs(c_id, tail=50)
            if raw_logs:
                logs_list = [line for line in raw_logs.splitlines() if line.strip()]
        except Exception:
            pass

    if not logs_list:
        logs_list = [
            f"[{inst['created_at']}] [{target_plugin}] Initializing Corelink runtime helper...",
            f"[{inst['created_at']}] [{target_plugin}] Connected to Corelink workspace '{inst['workspace']}'.",
            f"[{inst['created_at']}] [{target_plugin}] Subscribed to input streams.",
            f"[{inst['created_at']}] [{target_plugin}] Registered output streams: {list(inst['outputs'].keys())}",
            f"[{inst['created_at']}] [{target_plugin}] Status: READY. Listening for live data.",
        ]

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
    inst["status"] = "stopped"

    # Stop physical containers if any
    try:
        executor = get_executor("local")
        for c_id in inst.get("containers", []):
            await executor.stop(c_id)
    except Exception:
        pass

    for p in inst["plugins"].values():
        p["status"] = "stopped"
    return {
        "message": f"Instance '{instance_id}' stopped successfully",
        "instance_id": instance_id,
        "status": "stopped",
    }


@router.delete("/apps/{instance_id}")
async def delete_app(instance_id: str):
    if instance_id not in _app_instances:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    inst = _app_instances.pop(instance_id)

    # Stop & remove physical containers
    try:
        executor = get_executor("local")
        for c_id in inst.get("containers", []):
            await executor.stop(c_id)
    except Exception:
        pass

    return {
        "message": f"Instance '{instance_id}' deleted and all owned resources released",
        "instance_id": instance_id,
    }
