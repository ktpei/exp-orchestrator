"""
Pydantic schemas for the Corelink Plugin Framework (v1alpha1).
Implements the contract specification for:
- PluginManifest
- AppTemplate
- AppBindings
"""

from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, ConfigDict, Field, field_validator


class PortDefinition(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    schema_id: str = Field(..., alias="schema", description="Schema identifier e.g. corelink.numeric/v1")
    encoding: str = Field("application/json", description="Message encoding e.g. application/json")
    required: bool = Field(False, description="Whether port must be bound")


class ResourceRequirements(BaseModel):
    cpu: float = Field(1.0, description="CPU cores requested")
    memoryMiB: int = Field(256, description="Memory limit in MiB")
    gpuCount: int = Field(0, description="Number of GPUs requested")

    @field_validator("cpu")
    @classmethod
    def _validate_cpu(cls, v: float) -> float:
        if v <= 0:
            raise ValueError("cpu must be > 0")
        return v

    @field_validator("memoryMiB")
    @classmethod
    def _validate_mem(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("memoryMiB must be > 0")
        return v

    @field_validator("gpuCount")
    @classmethod
    def _validate_gpu(cls, v: int) -> int:
        if v < 0:
            raise ValueError("gpuCount must be >= 0")
        return v


class ProcessingPolicy(BaseModel):
    queueMessages: int = Field(16, description="Maximum queued messages")
    queueBytes: int = Field(1048576, description="Maximum queued bytes (1 MiB)")
    overflow: Literal["fail", "drop_oldest"] = Field("fail", description="Overflow policy: fail or drop_oldest")
    state: Literal["stateless", "stateful"] = Field("stateless", description="Statefulness: stateless or stateful")
    maxSessions: int = Field(1, description="Maximum concurrent sessions supported per container")

    @field_validator("queueMessages", "queueBytes", "maxSessions")
    @classmethod
    def _validate_positive(cls, v: int) -> int:
        if v < 1:
            raise ValueError("value must be >= 1")
        return v


class PluginManifest(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    apiVersion: str = Field("corelink.plugins/v1alpha1")
    kind: str = Field("Plugin")
    name: str
    version: str
    description: str = ""
    authors: List[str] = Field(default_factory=list)
    image: str
    inputs: Dict[str, PortDefinition] = Field(default_factory=dict)
    outputs: Dict[str, PortDefinition] = Field(default_factory=dict)
    parameters: Dict[str, Any] = Field(default_factory=dict)
    parameter_schema: Dict[str, Any] = Field(default_factory=dict)
    resources: ResourceRequirements = Field(default_factory=ResourceRequirements)
    processing: ProcessingPolicy = Field(default_factory=ProcessingPolicy)


class Connection(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    from_port: str = Field(..., alias="from", description="Source port e.g. inputs.sensor or scaler.scaled")
    to_port: str = Field(..., alias="to", description="Target port e.g. scaler.reading")


class AppPluginRef(BaseModel):
    plugin: str = Field(..., description="Plugin reference e.g. numeric-scale@1.0.0")
    parameters: Dict[str, Any] = Field(default_factory=dict)
    shared: bool = Field(False, description="Allow sharing a running multi-session plugin container")
    is_active: bool = Field(True, description="Whether plugin processing is active or bypassed")


class AppOutputRef(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    from_port: str = Field(..., alias="from", description="Plugin output e.g. scaler.scaled")


class AppTemplate(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    apiVersion: str = Field("corelink.plugins/v1alpha1")
    kind: str = Field("AppTemplate")
    name: str
    version: str
    description: str = ""
    inputs: Dict[str, PortDefinition] = Field(default_factory=dict)
    plugins: Dict[str, AppPluginRef] = Field(default_factory=dict)
    connections: List[Connection] = Field(default_factory=list)
    outputs: Dict[str, AppOutputRef] = Field(default_factory=dict)


class StreamBinding(BaseModel):
    workspace: str
    streamId: Any
    sessionId: Optional[str] = None


class AppBindings(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    apiVersion: str = Field("corelink.plugins/v1alpha1")
    kind: str = Field("AppBindings")
    server: str
    sessionId: Optional[str] = None
    inputs: Dict[str, StreamBinding] = Field(default_factory=dict)


class AppPlanResult(BaseModel):
    template_name: str
    template_version: str
    resolved_plugins: Dict[str, Any]
    resolved_connections: List[Dict[str, Any]]
    total_resources: Dict[str, Any]
    status: str = "ready_to_deploy"
    warnings: List[str] = Field(default_factory=list)
    errors: List[str] = Field(default_factory=list)


class AppInstanceStatus(BaseModel):
    instance_id: str
    template_name: str
    template_version: str
    status: str  # starting, ready, degraded, stopping, stopped, failed
    created_at: str
    updated_at: Optional[str] = None
    executor: str
    workspace: str
    owner_id: str = "anonymous"
    session_id: Optional[str] = None
    sharing_mode: str = "dedicated"
    plugins: Dict[str, Any] = Field(default_factory=dict)
    streams: Dict[str, Any] = Field(default_factory=dict)
    outputs: Dict[str, Any] = Field(default_factory=dict)
    containers: List[str] = Field(default_factory=list)
    errors: List[str] = Field(default_factory=list)


class ParameterUpdateRequest(BaseModel):
    parameters: Dict[str, Any]


class ParameterAnnounceRequest(BaseModel):
    parameters: Dict[str, Any]
    schema_info: Dict[str, Any] = Field(default_factory=dict)


class PluginToggleRequest(BaseModel):
    is_active: bool


class AppEvent(BaseModel):
    id: Optional[int] = None
    instance_id: str
    timestamp: str
    level: str = "INFO"
    event_type: str
    message: str
    details: Dict[str, Any] = Field(default_factory=dict)


class UserCreateRequest(BaseModel):
    username: str
    role: Literal["user", "admin"] = "user"


class AppAclUpdateRequest(BaseModel):
    user_id: str
    permission: Literal["viewer", "operator", "admin"]
