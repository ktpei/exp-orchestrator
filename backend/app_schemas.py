"""
Pydantic schemas for the Corelink Plugin Framework (v1alpha1).
Implements the contract specification for:
- PluginManifest
- AppTemplate
- AppBindings
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict, Field


class PortDefinition(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    schema_id: str = Field(..., alias="schema", description="Schema identifier e.g. corelink.numeric/v1")
    encoding: str = Field("application/json", description="Message encoding e.g. application/json")
    required: bool = Field(False, description="Whether port must be bound")


class ResourceRequirements(BaseModel):
    cpu: float = Field(1.0, description="CPU cores requested")
    memoryMiB: int = Field(256, description="Memory limit in MiB")
    gpuCount: int = Field(0, description="Number of GPUs requested")


class ProcessingPolicy(BaseModel):
    queueMessages: int = Field(16, description="Maximum queued messages")
    queueBytes: int = Field(1048576, description="Maximum queued bytes (1 MiB)")
    overflow: str = Field("fail", description="Overflow policy: fail or drop_oldest")
    state: str = Field("stateless", description="Statefulness: stateless or stateful")


class PluginManifest(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    apiVersion: str = Field("corelink.plugins/v1alpha1")
    kind: str = Field("Plugin")
    name: str
    version: str
    image: str
    inputs: Dict[str, PortDefinition] = Field(default_factory=dict)
    outputs: Dict[str, PortDefinition] = Field(default_factory=dict)
    parameters: Dict[str, Any] = Field(default_factory=dict)
    resources: ResourceRequirements = Field(default_factory=ResourceRequirements)
    processing: ProcessingPolicy = Field(default_factory=ProcessingPolicy)


class Connection(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    from_port: str = Field(..., alias="from", description="Source port e.g. inputs.sensor or scaler.scaled")
    to_port: str = Field(..., alias="to", description="Target port e.g. scaler.reading")


class AppPluginRef(BaseModel):
    plugin: str = Field(..., description="Plugin reference e.g. numeric-scale@1.0.0")
    parameters: Dict[str, Any] = Field(default_factory=dict)


class AppOutputRef(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    from_port: str = Field(..., alias="from", description="Plugin output e.g. scaler.scaled")


class AppTemplate(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    apiVersion: str = Field("corelink.plugins/v1alpha1")
    kind: str = Field("AppTemplate")
    name: str
    version: str
    inputs: Dict[str, PortDefinition] = Field(default_factory=dict)
    plugins: Dict[str, AppPluginRef] = Field(default_factory=dict)
    connections: List[Connection] = Field(default_factory=list)
    outputs: Dict[str, AppOutputRef] = Field(default_factory=dict)


class StreamBinding(BaseModel):
    workspace: str
    streamId: Any


class AppBindings(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    apiVersion: str = Field("corelink.plugins/v1alpha1")
    kind: str = Field("AppBindings")
    server: str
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
    executor: str
    workspace: str
    plugins: Dict[str, Any] = Field(default_factory=dict)
    streams: Dict[str, Any] = Field(default_factory=dict)
    outputs: Dict[str, Any] = Field(default_factory=dict)
