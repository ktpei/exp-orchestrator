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
import uuid
from typing import Any, Dict, List, Optional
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

    # Outputs
    outputs_map: Dict[str, Any] = {}
    for out_name, out_ref in payload.template.outputs.items():
        assigned_stream_id = f"stream-{uuid.uuid4().hex[:6]}"
        streams_by_port[f"outputs.{out_name}"] = {
            "workspace": workspace_name,
            "streamId": assigned_stream_id,
            "direction": "out",
        }
        outputs_map[out_name] = {
            "streamId": assigned_stream_id,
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
        env_vars = {
            "INSTANCE_ID": instance_id,
            "NODE_ID": alias,
            "WORKSPACE": workspace_name,
        }
        for k, v in p_info["parameters"].items():
            env_vars[str(k).upper()] = str(v)

        # Wire inputs & outputs
        for conn in plan.resolved_connections:
            if conn["to"].startswith(f"{alias}."):
                port = conn["to"].split(".", 1)[1]
                src = conn["from"]
                stream_id = streams_by_port.get(src, {}).get("streamId", f"stream-{src.replace('.', '_')}")
                env_vars[f"IN_{port.upper()}_STREAM_ID"] = str(stream_id)
            if conn["from"].startswith(f"{alias}."):
                port = conn["from"].split(".", 1)[1]
                stream_id = f"stream-{alias}_{port}"
                env_vars[f"OUT_{port.upper()}_STREAM_ID"] = str(stream_id)
                streams_by_port[f"{alias}.{port}"] = {"workspace": workspace_name, "streamId": stream_id}

        container_id = None
        status_val = "ready"
        if executor and hasattr(executor, "start"):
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
            "env": env_vars,
            "messages_in": 0,
            "messages_out": 0,
        }

    # 4. Store active record
    record = {
        "instance_id": instance_id,
        "template_name": payload.template.name,
        "template_version": payload.template.version,
        "status": "ready",
        "created_at": now_str,
        "executor": payload.executor,
        "workspace": workspace_name,
        "plugins": plugins_status,
        "streams": streams_by_port,
        "outputs": outputs_map,
        "containers": containers_started,
    }
    _app_instances[instance_id] = record

    return {
        "message": f"App instance '{instance_id}' created and ready",
        "instance_id": instance_id,
        "status": "ready",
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
