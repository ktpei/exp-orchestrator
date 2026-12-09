"""App Controller implementation for Corelink Plugin Framework (v1alpha1).

Provides persistent, authenticated control-plane APIs for:
- Plugin catalog registration and discovery
- AppTemplate DAG, port-contract, and binding validation/planning
- App lifecycle execution (run, live status, real logs, audit events, stop, delete)
- Multi-session container sharing & capacity scheduling
- Live runtime parameter updates, dynamic parameter announcement, and plugin bypass
"""

from __future__ import annotations

import asyncio
import datetime
import json
import os
import re
import uuid
from typing import Any, Dict, List, Optional, Tuple

import httpx
import nats
from fastapi import APIRouter, Depends, Header, HTTPException, Query
from pydantic import BaseModel

import broker_admin

from app_schemas import (
    AppAclUpdateRequest,
    AppBindings,
    AppPlanResult,
    AppTemplate,
    ParameterAnnounceRequest,
    ParameterUpdateRequest,
    PluginManifest,
    PluginToggleRequest,
    UserCreateRequest,
)
from app_store import AppStore
from dag import topological_order
from executors import ContainerSpec, get_executor
from workflow_types import Edge as DagEdge

router = APIRouter(prefix="/api/v1", tags=["App Controller"])

_store: Optional[AppStore] = None


def _utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def _seed_builtin_fixtures(store: AppStore) -> None:
    """Ensure sample plugins exist in the catalog for dev/demo."""
    builtins = [
        PluginManifest(
            name="numeric-scale",
            version="1.0.0",
            description="Scales incoming numeric stream readings by a configurable factor.",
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
        ),
        PluginManifest(
            name="caesar-cipher",
            version="1.0.0",
            description="Applies a Caesar cipher shift to incoming text streams.",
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
        ),
    ]
    for manifest in builtins:
        key = f"{manifest.name}@{manifest.version}"
        if store.get_plugin(key) is None:
            store.save_plugin(manifest)


def get_store() -> AppStore:
    """Return the active singleton AppStore, initializing on first use."""
    global _store
    if _store is None:
        _store = AppStore()
        _seed_builtin_fixtures(_store)
    return _store


def init_store(db_path: Optional[str] = None) -> AppStore:
    """(Re)initialize the AppStore for startup or isolated tests."""
    global _store
    if _store is not None:
        _store.close()
    _store = AppStore(db_path=db_path)
    _seed_builtin_fixtures(_store)
    return _store


_PERM_RANK = {"viewer": 1, "operator": 2, "admin": 3}


def _extract_token(authorization: Optional[str], x_api_token: Optional[str]) -> str:
    if authorization and authorization.lower().startswith("bearer "):
        return authorization[7:].strip()
    if x_api_token:
        return x_api_token.strip()
    return ""


def _resolve_principal(
    authorization: Optional[str] = Header(default=None),
    x_api_token: Optional[str] = Header(default=None),
    x_user_id: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    """Resolve authenticated principal from admin token, user token, or local dev mode."""
    expected = os.getenv("CORELINK_CONTROLLER_TOKEN", "").strip()
    auth_required = bool(expected) or os.getenv("CORELINK_AUTH_REQUIRED", "").strip() in ("1", "true", "yes")
    provided = _extract_token(authorization, x_api_token)

    if provided:
        if expected and provided == expected:
            return {"user_id": "admin", "username": "admin", "role": "admin", "authenticated": True}
        user = get_store().get_user_by_token(provided)
        if user:
            return {**user, "authenticated": True}
        raise HTTPException(status_code=401, detail="Invalid controller authentication token.")

    if auth_required:
        raise HTTPException(status_code=401, detail="Invalid or missing controller authentication token.")

    uid = (x_user_id or "anonymous").strip() or "anonymous"
    return {
        "user_id": uid,
        "username": uid,
        "role": "admin" if uid == "anonymous" else "user",
        "authenticated": False,
    }


def _require_auth(
    principal: Dict[str, Any] = Depends(_resolve_principal),
) -> Dict[str, Any]:
    return principal


def _check_app_permission(
    store: AppStore,
    inst: Dict[str, Any],
    principal: Dict[str, Any],
    min_perm: str,
) -> None:
    if principal.get("role") == "admin":
        return
    uid = principal.get("user_id", "anonymous")
    if inst.get("owner_id", "anonymous") in (uid, "anonymous"):
        return
    granted = store.get_app_acl(inst["instance_id"], uid)
    if granted and _PERM_RANK.get(granted, 0) >= _PERM_RANK.get(min_perm, 0):
        return
    raise HTTPException(
        status_code=403,
        detail=f"User '{uid}' lacks '{min_perm}' permission for instance '{inst['instance_id']}'.",
    )


def _resolve_executor_name(requested: str) -> str:
    """Normalize executor names and reject unsupported backends cleanly."""
    mapping = {
        "docker": "local",
        "local": "local",
        "noop": "noop",
        "kubernetes": "kubernetes",
        "k8s": "kubernetes",
    }
    if requested not in mapping:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Executor '{requested}' is not supported. "
                "Supported executors: 'docker' ('local'), 'kubernetes' ('k8s'), 'noop'."
            ),
        )
    return mapping[requested]


def _sanitize_token(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "_", value).strip("_") or "x"


def _resolve_nats_url(
    bindings: Optional[AppBindings] = None,
    *,
    for_container: bool = False,
) -> Tuple[str, Optional[str]]:
    url = os.getenv("NATS_URL", "").strip()
    if not url:
        if for_container:
            host = (
                os.getenv("NATS_PUBLIC_HOST", "").strip()
                or os.getenv("NATS_HOST", "").strip()
            )
        else:
            host = (
                os.getenv("NATS_HOST", "").strip()
                or os.getenv("NATS_PUBLIC_HOST", "").strip()
            )
        if not host and bindings and bindings.server and "://" in bindings.server:
            url = bindings.server
        elif host:
            port = os.getenv("NATS_PORT", "4222").strip()
            url = f"nats://{host}:{port}"
    token = os.getenv("NATS_TOKEN", "").strip() or None
    return url, token


async def _dispatch_control_message(subject: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Publish a live control-plane update over NATS if a broker URL is configured."""
    nats_url, nats_token = _resolve_nats_url(for_container=False)
    if not nats_url:
        return {
            "delivered": False,
            "transport": "none",
            "subject": subject,
            "note": "Control state persisted; NATS_URL/NATS_HOST not configured for broker push.",
        }
    try:
        nc = await nats.connect(
            nats_url,
            token=nats_token,
            connect_timeout=2.0,
            allow_reconnect=False,
        )
        try:
            await nc.publish(subject, json.dumps(payload).encode("utf-8"))
            await nc.flush(timeout=2.0)
        finally:
            await nc.close()
        return {"delivered": True, "transport": "nats", "subject": subject}
    except Exception as exc:
        return {
            "delivered": False,
            "transport": "nats",
            "subject": subject,
            "error": str(exc),
        }


# ---------------------------------------------------------------------------
# User Manager & ACL Endpoints (Diagram Pages 5 & 6)
# ---------------------------------------------------------------------------

@router.post("/users")
async def create_user(
    payload: UserCreateRequest,
    principal: Dict[str, Any] = Depends(_resolve_principal),
):
    store = get_store()
    existing_users = store.list_users()
    if existing_users and principal.get("role") != "admin":
        raise HTTPException(status_code=403, detail="Only admin can create additional users.")
    if store.get_user(payload.username):
        raise HTTPException(status_code=409, detail=f"User '{payload.username}' already exists.")
    return store.create_user(username=payload.username, role=payload.role)


@router.get("/users")
async def list_users(principal: Dict[str, Any] = Depends(_resolve_principal)):
    return get_store().list_users()


@router.get("/apps/{instance_id}/acl")
async def list_app_acl(
    instance_id: str,
    principal: Dict[str, Any] = Depends(_resolve_principal),
):
    store = get_store()
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    _check_app_permission(store, inst, principal, "viewer")
    return {
        "instance_id": instance_id,
        "owner_id": inst.get("owner_id", "anonymous"),
        "acl": store.list_app_acl(instance_id),
    }


@router.post("/apps/{instance_id}/acl")
async def set_app_acl(
    instance_id: str,
    payload: AppAclUpdateRequest,
    principal: Dict[str, Any] = Depends(_resolve_principal),
):
    store = get_store()
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    _check_app_permission(store, inst, principal, "admin")
    entry = store.set_app_acl(instance_id, payload.user_id, payload.permission)
    store.add_event(
        instance_id,
        "acl_updated",
        f"Granted '{payload.permission}' permission to '{payload.user_id}'.",
        details=entry,
    )
    return entry


# ---------------------------------------------------------------------------
# Plugin Registry Endpoints
# ---------------------------------------------------------------------------

@router.post("/plugins/register")
async def register_plugin(
    manifest: PluginManifest,
    principal: Dict[str, Any] = Depends(_require_auth),
):
    store = get_store()
    key = f"{manifest.name}@{manifest.version}"
    existing = store.get_plugin(key)
    if existing is not None:
        if existing.model_dump() != manifest.model_dump():
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Plugin '{key}' is already registered with different configuration. "
                    "Updates must produce a new version."
                ),
            )
    store.save_plugin(manifest, owner_id=principal.get("user_id", "anonymous"))
    return {
        "message": f"Plugin '{key}' registered successfully",
        "key": key,
        "image": manifest.image,
    }


@router.get("/plugins")
async def list_plugins():
    store = get_store()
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
            "processing": p.processing.model_dump(),
        }
        for key, p in store.list_plugins().items()
    ]


# ---------------------------------------------------------------------------
# App Planning & Validation Endpoints
# ---------------------------------------------------------------------------

class PlanRequest(BaseModel):
    template: AppTemplate
    bindings: Optional[AppBindings] = None


def _build_plan(tmpl: AppTemplate, bindings: Optional[AppBindings]) -> AppPlanResult:
    store = get_store()
    resolved_plugins: Dict[str, Any] = {}
    errors: List[str] = []
    warnings: List[str] = []
    total_cpu = 0.0
    total_mem = 0

    for alias, pref in tmpl.plugins.items():
        p = store.get_plugin(pref.plugin)
        if p is None:
            errors.append(
                f"Plugin '{pref.plugin}' referenced by alias '{alias}' is not registered in the catalog."
            )
            continue
        if pref.shared and p.processing.maxSessions <= 1:
            warnings.append(
                f"Plugin alias '{alias}' requests shared mode, but '{pref.plugin}' sets maxSessions=1; "
                "a dedicated container will be used."
            )
        resolved_plugins[alias] = {
            "plugin_key": pref.plugin,
            "image": p.image,
            "inputs": {k: v.model_dump(by_alias=True) for k, v in p.inputs.items()},
            "outputs": {k: v.model_dump(by_alias=True) for k, v in p.outputs.items()},
            "parameters": {**p.parameters, **pref.parameters},
            "resources": p.resources.model_dump(),
            "processing": p.processing.model_dump(),
            "shared": pref.shared,
            "is_active": pref.is_active,
        }
        total_cpu += p.resources.cpu
        total_mem += p.resources.memoryMiB

    resolved_conns: List[Dict[str, Any]] = []
    connected_inputs: Dict[str, set[str]] = {alias: set() for alias in resolved_plugins}
    dag_edges: List[DagEdge] = []

    for conn in tmpl.connections:
        from_parts = conn.from_port.split(".", 1)
        to_parts = conn.to_port.split(".", 1)
        if len(from_parts) != 2 or len(to_parts) != 2:
            errors.append(
                f"Invalid connection format '{conn.from_port}' -> '{conn.to_port}'. Must be <node>.<port>"
            )
            continue

        src_node, src_port = from_parts
        dst_node, dst_port = to_parts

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

        dst_schema = None
        dst_encoding = None
        if dst_node in resolved_plugins:
            plugin_inputs = resolved_plugins[dst_node]["inputs"]
            if dst_port not in plugin_inputs:
                errors.append(f"Port '{dst_port}' not found on plugin input '{dst_node}'.")
            else:
                dst_schema = plugin_inputs[dst_port]["schema"]
                dst_encoding = plugin_inputs[dst_port]["encoding"]
                connected_inputs[dst_node].add(dst_port)
        else:
            errors.append(f"Unknown destination node '{dst_node}'.")

        if src_node in resolved_plugins and dst_node in resolved_plugins:
            dag_edges.append(DagEdge(src=src_node, dst=dst_node))

        if src_schema and dst_schema:
            if src_schema != dst_schema:
                errors.append(
                    f"Schema mismatch on {conn.from_port} ({src_schema}) -> {conn.to_port} ({dst_schema})"
                )
            if src_encoding != dst_encoding:
                warnings.append(
                    f"Encoding mismatch on {conn.from_port} ({src_encoding}) -> {conn.to_port} ({dst_encoding})"
                )

        resolved_conns.append(
            {
                "from": conn.from_port,
                "to": conn.to_port,
                "schema": src_schema or dst_schema,
                "encoding": src_encoding or dst_encoding,
            }
        )

    # Cycle detection across plugin graph
    if resolved_plugins and dag_edges:
        try:
            topological_order(list(resolved_plugins.keys()), dag_edges)
        except ValueError:
            errors.append("Cycle detected in template plugin connections.")

    # Required plugin input ports must be connected
    for alias, p_info in resolved_plugins.items():
        for port_name, port_def in p_info["inputs"].items():
            if port_def.get("required") and port_name not in connected_inputs.get(alias, set()):
                errors.append(f"Required input port '{alias}.{port_name}' is not connected.")

    # Template outputs must point to valid plugin output ports
    for out_name, out_ref in tmpl.outputs.items():
        parts = out_ref.from_port.split(".", 1)
        if len(parts) != 2 or parts[0] not in resolved_plugins:
            errors.append(f"Template output '{out_name}' references unknown source '{out_ref.from_port}'.")
            continue
        src_node, src_port = parts
        if src_port not in resolved_plugins[src_node]["outputs"]:
            errors.append(f"Template output '{out_name}' references missing port '{out_ref.from_port}'.")

    # Bindings validation
    if bindings:
        for inp_name in bindings.inputs:
            if inp_name not in tmpl.inputs:
                warnings.append(
                    f"Binding provided for '{inp_name}' which is not an input port in '{tmpl.name}'."
                )
        for inp_name, inp_def in tmpl.inputs.items():
            if inp_def.required and inp_name not in bindings.inputs:
                errors.append(f"Required template input '{inp_name}' is missing in bindings.")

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


@router.post("/apps/plan")
async def plan_app(payload: PlanRequest) -> AppPlanResult:
    return _build_plan(payload.template, payload.bindings)


# ---------------------------------------------------------------------------
# App Execution Endpoints
# ---------------------------------------------------------------------------

class RunRequest(BaseModel):
    template: AppTemplate
    bindings: Optional[AppBindings] = None
    executor: str = "docker"
    sharing_mode: str = "dedicated"  # dedicated | shared | hybrid
    session_id: Optional[str] = None
    transport: str = "broker"  # broker | shm (co-located pod shared memory)
    shm_dir: Optional[str] = None
    broker_mode: str = "core"  # core | jetstream
    wait_for_health: bool = False


def _build_plugin_env(
    *,
    instance_id: str,
    alias: str,
    workspace: str,
    session_id: str,
    p_info: Dict[str, Any],
    plan: AppPlanResult,
    streams_by_port: Dict[str, Any],
    bindings: Optional[AppBindings],
    broker_mode: str = "core",
) -> Dict[str, str]:
    env_vars: Dict[str, str] = {
        "INSTANCE_ID": instance_id,
        "NODE_ID": alias,
        "WORKSPACE": workspace,
        "SESSION_ID": session_id,
        "BROKER_MODE": broker_mode,
        "IS_ACTIVE": "true" if p_info.get("is_active", True) else "false",
        "CONTROL_SUBJECT": f"app.{instance_id}.{_sanitize_token(alias)}.control",
        "QUEUE_MESSAGES": str(p_info["processing"]["queueMessages"]),
        "QUEUE_BYTES": str(p_info["processing"]["queueBytes"]),
        "QUEUE_OVERFLOW": str(p_info["processing"]["overflow"]),
        "PROCESSING_STATE": str(p_info["processing"]["state"]),
    }

    if broker_mode == "jetstream":
        env_vars["JETSTREAM_STREAM"] = f"workflow_{instance_id}"

    for s3_var in (
        "S3_ENDPOINT",
        "S3_ACCESS_KEY",
        "S3_SECRET_KEY",
        "BLOB_INLINE_THRESHOLD_BYTES",
    ):
        val = os.getenv(s3_var, "").strip()
        if val:
            env_vars[s3_var] = val
    s3_bucket = os.getenv("S3_BUCKET", "").strip()
    if s3_bucket or os.getenv("S3_ENDPOINT"):
        env_vars["S3_BUCKET"] = s3_bucket or f"workspace-{instance_id}"

    nats_url, nats_token = _resolve_nats_url(bindings, for_container=True)
    if nats_url:
        env_vars["NATS_URL"] = nats_url
    if nats_token:
        env_vars["NATS_TOKEN"] = nats_token

    for k, v in p_info["parameters"].items():
        key_upper = _sanitize_token(str(k)).upper()
        env_vars[f"PARAM_{key_upper}"] = str(v)
        env_vars[key_upper] = str(v)

    for port_name in p_info["outputs"]:
        port_key = f"{alias}.{port_name}"
        if port_key not in streams_by_port:
            streams_by_port[port_key] = {
                "workspace": workspace,
                "streamId": f"deploy.{instance_id}.{_sanitize_token(alias)}_{_sanitize_token(port_name)}",
                "direction": "out",
            }
        env_vars[f"OUT_{port_name.upper()}_STREAM_ID"] = str(streams_by_port[port_key]["streamId"])

    for conn in plan.resolved_connections:
        if conn["to"].startswith(f"{alias}."):
            port = conn["to"].split(".", 1)[1]
            src = conn["from"]
            default_subj = f"deploy.{instance_id}.{_sanitize_token(src)}"
            stream_id = streams_by_port.get(src, {}).get("streamId", default_subj)
            env_vars[f"IN_{port.upper()}_STREAM_ID"] = str(stream_id)
            if broker_mode == "jetstream":
                env_vars[f"IN_{port.upper()}_CONSUMER"] = _sanitize_token(
                    f"plg-{instance_id}-{alias}-{port}"
                )
            shm_name = streams_by_port.get(src, {}).get("shmChannel")
            if shm_name:
                env_vars[f"SHM_IN_{port.upper()}"] = shm_name
        if conn["from"].startswith(f"{alias}."):
            port = conn["from"].split(".", 1)[1]
            port_key = f"{alias}.{port}"
            shm_name = streams_by_port.get(port_key, {}).get("shmChannel")
            if shm_name:
                env_vars[f"SHM_OUT_{port.upper()}"] = shm_name

    return env_vars


async def _rollback_containers(executor: Any, owned_containers: List[str]) -> List[str]:
    errors: List[str] = []
    for c_id in owned_containers:
        try:
            ok = await executor.stop(c_id)
            if not ok:
                errors.append(f"Failed to stop container '{c_id}' during rollback")
        except Exception as exc:
            errors.append(f"Error stopping container '{c_id}' during rollback: {exc}")
    return errors


async def _poll_container_health(host: str, port: int, timeout_s: float = 10.0) -> bool:
    """Poll a plugin's HTTP /health endpoint until it returns HTTP 200 or times out."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    url = f"http://{host}:{port}/health"
    async with httpx.AsyncClient(timeout=1.5) as hc:
        while asyncio.get_running_loop().time() < deadline:
            try:
                resp = await hc.get(url)
                if resp.status_code == 200:
                    return True
            except Exception:
                pass
            await asyncio.sleep(0.2)
    return False


@router.post("/apps/run")
async def run_app(
    payload: RunRequest,
    principal: Dict[str, Any] = Depends(_require_auth),
):
    store = get_store()
    plan = _build_plan(payload.template, payload.bindings)
    if plan.errors:
        raise HTTPException(
            status_code=400,
            detail={"message": "Validation failed", "errors": plan.errors},
        )

    exec_strategy = _resolve_executor_name(payload.executor)
    try:
        executor = get_executor(exec_strategy)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    instance_id = f"app-{uuid.uuid4().hex[:8]}"
    session_id = (
        payload.session_id
        or (payload.bindings.sessionId if payload.bindings else None)
        or f"sess-{uuid.uuid4().hex[:8]}"
    )
    workspace_name = f"{payload.template.name}-{instance_id}"
    now_str = _utc_now()

    if payload.broker_mode == "jetstream" and os.getenv("NATS_HOST"):
        try:
            await broker_admin.provision_deployment(instance_id, jetstream=True)
        except broker_admin.BrokerAdminError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    streams_by_port: Dict[str, Any] = {}
    if payload.bindings:
        for port, b in payload.bindings.inputs.items():
            streams_by_port[f"inputs.{port}"] = {
                "workspace": b.workspace,
                "streamId": str(b.streamId),
                "sessionId": b.sessionId or session_id,
                "direction": "in",
            }
    for port in payload.template.inputs:
        key = f"inputs.{port}"
        if key not in streams_by_port:
            streams_by_port[key] = {
                "workspace": workspace_name,
                "streamId": f"deploy.{instance_id}.inputs_{_sanitize_token(port)}",
                "sessionId": session_id,
                "direction": "in",
            }

    # Pre-assign deterministic internal & external output streams (+ shm channels when transport='shm')
    shm_dir = payload.shm_dir or os.getenv("CORELINK_SHM_DIR", "/dev/shm")
    for alias, p_info in plan.resolved_plugins.items():
        for port_name in p_info["outputs"]:
            port_key = f"{alias}.{port_name}"
            entry: Dict[str, Any] = {
                "workspace": workspace_name,
                "streamId": f"deploy.{instance_id}.{_sanitize_token(alias)}_{_sanitize_token(port_name)}",
                "direction": "out",
            }
            if payload.transport == "shm":
                entry["shmChannel"] = f"shm_{_sanitize_token(instance_id)}_{_sanitize_token(alias)}_{_sanitize_token(port_name)}"
            streams_by_port[port_key] = entry

    outputs_map: Dict[str, Any] = {}
    for out_name, out_ref in payload.template.outputs.items():
        producer_stream = streams_by_port.get(out_ref.from_port, {})
        outputs_map[out_name] = {
            "streamId": producer_stream.get("streamId"),
            "workspace": workspace_name,
            "from": out_ref.from_port,
        }

    plugins_status: Dict[str, Any] = {}
    containers_started: List[str] = []
    newly_launched_containers: List[str] = []
    shared_attachments: List[str] = []
    launch_errors: List[str] = []

    # Co-located multi-container K8s Pod launch when transport='shm' and using Kubernetes
    if (
        payload.transport == "shm"
        and exec_strategy == "kubernetes"
        and hasattr(executor, "start_pod_group")
        and len(plan.resolved_plugins) > 0
    ):
        pod_specs: List[ContainerSpec] = []
        aliases_in_order = list(plan.resolved_plugins.keys())
        for alias in aliases_in_order:
            p_info = plan.resolved_plugins[alias]
            env_vars = _build_plugin_env(
                instance_id=instance_id,
                alias=alias,
                workspace=workspace_name,
                session_id=session_id,
                p_info=p_info,
                plan=plan,
                streams_by_port=streams_by_port,
                bindings=payload.bindings,
                broker_mode=payload.broker_mode,
            )
            env_vars["SHM_DIR"] = shm_dir
            node_id = f"{instance_id[-6:]}-{alias[:5]}"
            env_vars["CONTAINER_CONTROL_SUBJECT"] = f"container.{_sanitize_token(instance_id)}.control"
            gpu_count = int(p_info["resources"].get("gpuCount", 0) or 0)
            pod_specs.append(
                ContainerSpec(
                    node_id=node_id,
                    image=p_info["image"],
                    env_vars=env_vars,
                    cpu=p_info["resources"]["cpu"],
                    memory_mb=p_info["resources"]["memoryMiB"],
                    gpu=str(gpu_count) if gpu_count > 0 else None,
                )
            )
        statuses = await executor.start_pod_group(instance_id, pod_specs)
        for alias, spec, st in zip(aliases_in_order, pod_specs, statuses):
            p_info = plan.resolved_plugins[alias]
            if st.status == "failed" or not st.container_id:
                launch_errors.append(f"Pod group failed for '{alias}': {st.error}")
                continue
            if st.container_id not in containers_started:
                containers_started.append(st.container_id)
                newly_launched_containers.append(st.container_id)
                store.register_container(
                    container_id=st.container_id,
                    plugin_key=f"pod:{payload.template.name}",
                    image=p_info["image"],
                    executor=exec_strategy,
                    max_sessions=1,
                    cpu=sum(s.cpu or 0 for s in pod_specs),
                    memory_mib=sum(s.memory_mb or 0 for s in pod_specs),
                    status=st.status,
                    control_subject=spec.env_vars["CONTAINER_CONTROL_SUBJECT"],
                )
            plugins_status[alias] = {
                "plugin_key": p_info["plugin_key"],
                "image": p_info["image"],
                "status": st.status,
                "container_id": st.container_id,
                "cpu": p_info["resources"]["cpu"],
                "memoryMiB": p_info["resources"]["memoryMiB"],
                "parameters": p_info["parameters"],
                "announced_parameters": {},
                "is_active": p_info.get("is_active", True),
                "is_shared": False,
                "session_id": session_id,
                "env": spec.env_vars,
                "messages_in": 0,
                "messages_out": 0,
            }
        if not launch_errors:
            store.add_event(
                instance_id,
                "pod_group_started",
                f"Started co-located K8s Pod '{containers_started[0]}' sharing {shm_dir}.",
                details={"containers": containers_started, "shm_dir": shm_dir},
            )
    else:
        for alias, p_info in plan.resolved_plugins.items():
            env_vars = _build_plugin_env(
                instance_id=instance_id,
                alias=alias,
                workspace=workspace_name,
                session_id=session_id,
                p_info=p_info,
                plan=plan,
                streams_by_port=streams_by_port,
                bindings=payload.bindings,
                broker_mode=payload.broker_mode,
            )
            if payload.transport == "shm":
                env_vars["SHM_DIR"] = shm_dir

            max_sessions = int(p_info["processing"].get("maxSessions", 1))
            wants_shared = (
                payload.sharing_mode in ("shared", "hybrid") or p_info.get("shared", False)
            ) and max_sessions > 1

            reused_row = (
                store.find_available_shared_container(p_info["plugin_key"], exec_strategy)
                if wants_shared
                else None
            )

            if reused_row is not None:
                container_id = reused_row["container_id"]
                container_ctrl = reused_row.get("control_subject") or (
                    f"app.container.{_sanitize_token(container_id)}.control"
                )
                env_vars["CONTAINER_CONTROL_SUBJECT"] = container_ctrl
                store.increment_container_sessions(container_id)
                shared_attachments.append(container_id)
                containers_started.append(container_id)
                status_val = reused_row["status"]
                is_shared = True
                await _dispatch_control_message(
                    container_ctrl,
                    {
                        "type": "session_bind",
                        "instance_id": instance_id,
                        "session_id": session_id,
                        "alias": alias,
                        "control_subject": env_vars["CONTROL_SUBJECT"],
                        "parameters": p_info["parameters"],
                        "is_active": p_info.get("is_active", True),
                        "in_streams": {
                            k[len("IN_"):-len("_STREAM_ID")].lower(): v
                            for k, v in env_vars.items()
                            if k.startswith("IN_") and k.endswith("_STREAM_ID")
                        },
                        "out_streams": {
                            k[len("OUT_"):-len("_STREAM_ID")].lower(): v
                            for k, v in env_vars.items()
                            if k.startswith("OUT_") and k.endswith("_STREAM_ID")
                        },
                    },
                )
                store.add_event(
                    instance_id,
                    "session_attached",
                    f"Attached session '{session_id}' to shared container '{container_id}' for '{alias}'.",
                    details={"container_id": container_id, "plugin_key": p_info["plugin_key"]},
                )
            else:
                is_shared = wants_shared
                node_id = f"{instance_id[-6:]}-{alias[:5]}"
                container_ctrl = f"container.{_sanitize_token(node_id)}.control"
                env_vars["CONTAINER_CONTROL_SUBJECT"] = container_ctrl
                gpu_count = int(p_info["resources"].get("gpuCount", 0) or 0)
                spec = ContainerSpec(
                    node_id=node_id,
                    image=p_info["image"],
                    env_vars=env_vars,
                    cpu=p_info["resources"]["cpu"],
                    memory_mb=p_info["resources"]["memoryMiB"],
                    gpu=str(gpu_count) if gpu_count > 0 else None,
                )
                try:
                    c_status = await executor.start(spec)
                except Exception as exc:
                    launch_errors.append(f"Plugin '{alias}' failed to start: {exc}")
                    break

                if c_status.status == "failed" or not c_status.container_id:
                    err_msg = c_status.error or "container start returned no container_id"
                    launch_errors.append(f"Plugin '{alias}' failed to start: {err_msg}")
                    break

                if payload.wait_for_health and c_status.host and spec.ports:
                    host_port = next(iter(spec.ports.values()))
                    healthy = await _poll_container_health(c_status.host, host_port)
                    if not healthy:
                        newly_launched_containers.append(c_status.container_id)
                        launch_errors.append(
                            f"Plugin '{alias}' failed HTTP /health readiness check on {c_status.host}:{host_port}"
                        )
                        break

                container_id = c_status.container_id
                status_val = c_status.status
                containers_started.append(container_id)
                newly_launched_containers.append(container_id)
                store.register_container(
                    container_id=container_id,
                    plugin_key=p_info["plugin_key"],
                    image=p_info["image"],
                    executor=exec_strategy,
                    max_sessions=max_sessions if wants_shared else 1,
                    cpu=p_info["resources"]["cpu"],
                    memory_mib=p_info["resources"]["memoryMiB"],
                    status=status_val,
                    control_subject=container_ctrl,
                )
                store.add_event(
                    instance_id,
                    "container_started",
                    f"Started container '{container_id}' for plugin '{alias}' ({p_info['image']}).",
                    details={"container_id": container_id, "executor": exec_strategy},
                )

            plugins_status[alias] = {
                "plugin_key": p_info["plugin_key"],
                "image": p_info["image"],
                "status": status_val,
                "container_id": container_id,
                "cpu": p_info["resources"]["cpu"],
                "memoryMiB": p_info["resources"]["memoryMiB"],
                "parameters": p_info["parameters"],
                "announced_parameters": {},
                "is_active": p_info.get("is_active", True),
                "is_shared": is_shared,
                "session_id": session_id,
                "env": env_vars,
                "messages_in": 0,
                "messages_out": 0,
            }

    if launch_errors:
        rollback_errors = await _rollback_containers(executor, newly_launched_containers)
        for c_id in newly_launched_containers + shared_attachments:
            store.release_container_session(c_id)
        store.add_event(
            instance_id,
            "launch_failed",
            "; ".join(launch_errors + rollback_errors),
            level="ERROR",
        )
        raise HTTPException(
            status_code=502,
            detail={
                "message": "App launch failed; launched containers were rolled back.",
                "instance_id": instance_id,
                "errors": launch_errors + rollback_errors,
            },
        )

    app_status = "ready"
    owner_id = principal.get("user_id", "anonymous")
    record = {
        "instance_id": instance_id,
        "template_name": payload.template.name,
        "template_version": payload.template.version,
        "owner_id": owner_id,
        "status": app_status,
        "created_at": now_str,
        "updated_at": now_str,
        "executor": payload.executor,
        "workspace": workspace_name,
        "session_id": session_id,
        "sharing_mode": payload.sharing_mode,
        "plugins": plugins_status,
        "streams": streams_by_port,
        "outputs": outputs_map,
        "containers": containers_started,
        "errors": [],
    }
    store.save_app(record)
    store.add_event(
        instance_id,
        "app_ready",
        f"App '{payload.template.name}' ready in workspace '{workspace_name}' (session '{session_id}').",
    )

    return {
        "message": f"App instance '{instance_id}' created and ready",
        "instance_id": instance_id,
        "status": app_status,
        "workspace": workspace_name,
        "session_id": session_id,
        "sharing_mode": payload.sharing_mode,
        "transport": payload.transport,
        "broker_mode": payload.broker_mode,
        "outputs": outputs_map,
        "containers": containers_started,
    }


@router.get("/apps")
async def list_apps(principal: Dict[str, Any] = Depends(_resolve_principal)):
    store = get_store()
    apps = store.list_apps()
    if principal.get("role") == "admin":
        return apps
    uid = principal.get("user_id", "anonymous")
    return [
        a for a in apps
        if a.get("owner_id") in (uid, "anonymous") or store.get_app_acl(a["instance_id"], uid)
    ]


@router.get("/apps/{instance_id}/status")
async def get_app_status(
    instance_id: str,
    principal: Dict[str, Any] = Depends(_resolve_principal),
):
    store = get_store()
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    _check_app_permission(store, inst, principal, "viewer")

    if inst["status"] not in ("stopped", "failed"):
        exec_strategy = _resolve_executor_name(inst["executor"])
        executor = get_executor(exec_strategy)
        degraded = False
        changed = False
        for alias, p in inst["plugins"].items():
            c_id = p.get("container_id")
            if not c_id or exec_strategy == "noop":
                continue
            try:
                live = await executor.status(c_id)
                if live.status != p["status"]:
                    p["status"] = live.status
                    changed = True
                if live.status in ("exited", "dead", "failed", "unknown", "removing"):
                    degraded = True
            except Exception:
                p["status"] = "unknown"
                degraded = True
                changed = True

        new_status = "degraded" if degraded else "ready"
        if new_status != inst["status"] or changed:
            inst["status"] = new_status
            inst["updated_at"] = _utc_now()
            store.save_app(inst)
    return inst


@router.get("/apps/{instance_id}/logs")
async def get_app_logs(
    instance_id: str,
    plugin: Optional[str] = None,
    tail: int = Query(50, ge=1, le=2000),
    principal: Dict[str, Any] = Depends(_resolve_principal),
):
    store = get_store()
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    _check_app_permission(store, inst, principal, "viewer")

    target_plugin = plugin or next(iter(inst["plugins"].keys()), None)
    if not target_plugin or target_plugin not in inst["plugins"]:
        raise HTTPException(status_code=404, detail=f"Plugin '{plugin}' not found on instance '{instance_id}'")

    plugin_entry = inst["plugins"][target_plugin]
    c_id = plugin_entry.get("container_id")
    exec_strategy = _resolve_executor_name(inst.get("executor", "docker"))
    is_simulated = exec_strategy == "noop" or (c_id or "").startswith("noop-")

    if is_simulated:
        return {
            "instance_id": instance_id,
            "plugin": target_plugin,
            "container_id": c_id,
            "simulated": True,
            "logs": [f"[noop] Simulated container '{c_id}' — no runtime logs produced."],
        }

    if not c_id:
        raise HTTPException(
            status_code=409,
            detail=f"Plugin '{target_plugin}' has no container_id attached.",
        )

    executor = get_executor(exec_strategy)
    try:
        raw_logs = await executor.logs(c_id, tail=tail)
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to retrieve logs for container '{c_id}': {exc}",
        ) from exc

    lines = [line for line in raw_logs.splitlines() if line.strip()] if raw_logs else []
    return {
        "instance_id": instance_id,
        "plugin": target_plugin,
        "container_id": c_id,
        "simulated": False,
        "logs": lines,
    }


@router.get("/apps/{instance_id}/events")
async def get_app_events(
    instance_id: str,
    principal: Dict[str, Any] = Depends(_resolve_principal),
):
    store = get_store()
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    _check_app_permission(store, inst, principal, "viewer")
    return {
        "instance_id": instance_id,
        "events": store.list_events(instance_id),
    }


# ---------------------------------------------------------------------------
# Live Runtime Parameters, Announcement & Plugin Bypass (Diagram Pages 4, 5, 7)
# ---------------------------------------------------------------------------

def _get_plugin_or_404(store: AppStore, instance_id: str, alias: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    if alias not in inst["plugins"]:
        raise HTTPException(status_code=404, detail=f"Plugin alias '{alias}' not found on '{instance_id}'")
    return inst, inst["plugins"][alias]


@router.get("/apps/{instance_id}/plugins/{alias}/parameters")
async def get_plugin_parameters(instance_id: str, alias: str):
    store = get_store()
    _, plugin_entry = _get_plugin_or_404(store, instance_id, alias)
    return {
        "instance_id": instance_id,
        "plugin": alias,
        "is_active": plugin_entry["is_active"],
        "parameters": plugin_entry["parameters"],
        "announced_parameters": plugin_entry.get("announced_parameters", {}),
    }


@router.post("/apps/{instance_id}/plugins/{alias}/parameters")
async def update_plugin_parameters(
    instance_id: str,
    alias: str,
    payload: ParameterUpdateRequest,
    principal: Dict[str, Any] = Depends(_require_auth),
):
    store = get_store()
    inst, plugin_entry = _get_plugin_or_404(store, instance_id, alias)
    _check_app_permission(store, inst, principal, "operator")
    merged = {**plugin_entry.get("parameters", {}), **payload.parameters}
    store.update_plugin_parameters(instance_id, alias, merged)

    subject = plugin_entry["env"].get("CONTAINER_CONTROL_SUBJECT") or plugin_entry["env"].get(
        "CONTROL_SUBJECT",
        f"app.{instance_id}.{_sanitize_token(alias)}.control",
    )
    delivery = await _dispatch_control_message(
        subject,
        {
            "type": "set_parameters",
            "instance_id": instance_id,
            "session_id": inst.get("session_id"),
            "alias": alias,
            "parameters": merged,
        },
    )
    store.add_event(
        instance_id,
        "parameter_updated",
        f"Updated parameters for '{alias}': {payload.parameters}",
        details={"parameters": merged, "delivery": delivery},
    )
    return {
        "instance_id": instance_id,
        "plugin": alias,
        "parameters": merged,
        "delivery": delivery,
    }


@router.post("/apps/{instance_id}/plugins/{alias}/announce", dependencies=[Depends(_require_auth)])
async def announce_plugin_parameters(instance_id: str, alias: str, payload: ParameterAnnounceRequest):
    store = get_store()
    _, plugin_entry = _get_plugin_or_404(store, instance_id, alias)
    announced = {
        **plugin_entry.get("announced_parameters", {}),
        **payload.parameters,
    }
    if payload.schema_info:
        announced["_schema"] = payload.schema_info
    store.update_announced_parameters(instance_id, alias, announced)
    store.add_event(
        instance_id,
        "parameter_announced",
        f"Plugin '{alias}' announced parameters: {list(payload.parameters.keys())}",
        details={"announced_parameters": announced},
    )
    return {
        "instance_id": instance_id,
        "plugin": alias,
        "announced_parameters": announced,
    }


@router.post("/apps/{instance_id}/plugins/{alias}/toggle")
async def toggle_plugin(
    instance_id: str,
    alias: str,
    payload: PluginToggleRequest,
    principal: Dict[str, Any] = Depends(_require_auth),
):
    store = get_store()
    inst, plugin_entry = _get_plugin_or_404(store, instance_id, alias)
    _check_app_permission(store, inst, principal, "operator")
    store.update_plugin_active(instance_id, alias, payload.is_active)

    subject = plugin_entry["env"].get("CONTAINER_CONTROL_SUBJECT") or plugin_entry["env"].get(
        "CONTROL_SUBJECT",
        f"app.{instance_id}.{_sanitize_token(alias)}.control",
    )
    delivery = await _dispatch_control_message(
        subject,
        {
            "type": "toggle_active",
            "instance_id": instance_id,
            "session_id": inst.get("session_id"),
            "alias": alias,
            "is_active": payload.is_active,
        },
    )
    state_label = "active" if payload.is_active else "bypassed"
    store.add_event(
        instance_id,
        "plugin_toggled",
        f"Plugin '{alias}' set to {state_label}.",
        details={"is_active": payload.is_active, "delivery": delivery},
    )
    return {
        "instance_id": instance_id,
        "plugin": alias,
        "is_active": payload.is_active,
        "state": state_label,
        "delivery": delivery,
    }


@router.get("/containers")
async def list_runtime_containers():
    """Inspect active/stopped runtime container pool and multi-session counts."""
    return get_store().list_runtime_containers()


@router.get("/apps/{instance_id}/stream-stats")
async def get_app_stream_stats(
    instance_id: str,
    principal: Dict[str, Any] = Depends(_resolve_principal),
):
    """Poll NATS JetStream stream & consumer lag metrics for backpressure visibility."""
    store = get_store()
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    _check_app_permission(store, inst, principal, "viewer")
    return await broker_admin.get_jetstream_stats(instance_id)


# ---------------------------------------------------------------------------
# Stop & Delete (with verified cleanup)
# ---------------------------------------------------------------------------

async def _teardown_instance_containers(store: AppStore, inst: Dict[str, Any]) -> List[str]:
    exec_strategy = _resolve_executor_name(inst.get("executor", "docker"))
    executor = get_executor(exec_strategy)
    cleanup_errors: List[str] = []

    seen: set[str] = set()
    for c_id in inst.get("containers", []):
        if not c_id or c_id in seen:
            continue
        seen.add(c_id)
        remaining = store.release_container_session(c_id)
        if remaining > 0:
            # Shared container still serves other active sessions
            continue
        try:
            ok = await executor.stop(c_id)
            if not ok:
                cleanup_errors.append(f"Executor failed to stop/remove container '{c_id}'.")
        except Exception as exc:
            cleanup_errors.append(f"Error stopping container '{c_id}': {exc}")
    return cleanup_errors


@router.post("/apps/{instance_id}/stop")
async def stop_app(
    instance_id: str,
    principal: Dict[str, Any] = Depends(_require_auth),
):
    store = get_store()
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    _check_app_permission(store, inst, principal, "operator")

    cleanup_errors = await _teardown_instance_containers(store, inst)
    if cleanup_errors:
        inst["status"] = "degraded"
        inst["errors"] = cleanup_errors
        inst["updated_at"] = _utc_now()
        store.save_app(inst)
        store.add_event(
            instance_id,
            "stop_failed",
            "; ".join(cleanup_errors),
            level="ERROR",
        )
        raise HTTPException(
            status_code=500,
            detail={
                "message": f"Cleanup failed while stopping '{instance_id}'",
                "errors": cleanup_errors,
            },
        )

    inst["status"] = "stopped"
    inst["errors"] = []
    inst["updated_at"] = _utc_now()
    for p in inst["plugins"].values():
        p["status"] = "stopped"
    store.save_app(inst)
    store.add_event(instance_id, "app_stopped", f"Instance '{instance_id}' stopped cleanly.")
    return {
        "message": f"Instance '{instance_id}' stopped successfully",
        "instance_id": instance_id,
        "status": "stopped",
    }


@router.delete("/apps/{instance_id}")
async def delete_app(
    instance_id: str,
    principal: Dict[str, Any] = Depends(_require_auth),
):
    store = get_store()
    inst = store.get_app(instance_id)
    if inst is None:
        raise HTTPException(status_code=404, detail=f"Instance '{instance_id}' not found")
    _check_app_permission(store, inst, principal, "admin")

    cleanup_errors = await _teardown_instance_containers(store, inst)
    await broker_admin.unprovision_deployment(instance_id, jetstream=True)
    if cleanup_errors:
        inst["status"] = "degraded"
        inst["errors"] = cleanup_errors
        inst["updated_at"] = _utc_now()
        store.save_app(inst)
        store.add_event(
            instance_id,
            "delete_failed",
            "; ".join(cleanup_errors),
            level="ERROR",
        )
        raise HTTPException(
            status_code=500,
            detail={
                "message": f"Cleanup failed while deleting '{instance_id}'; record retained.",
                "errors": cleanup_errors,
            },
        )

    store.delete_app(instance_id)
    return {
        "message": f"Instance '{instance_id}' deleted and all owned resources released",
        "instance_id": instance_id,
    }
