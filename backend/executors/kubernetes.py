"""Kubernetes pod executor using kubectl CLI.

Launches each plugin container as a Kubernetes Pod with:
- Resource requests & limits (CPU, memoryMiB, optional GPU)
- Shared-memory emptyDir volume mounted at /dev/shm
- Environment variables & container port declarations
"""

from __future__ import annotations

import json
import re
import subprocess
from typing import Any, Dict, List, Optional

from .base import ContainerSpec, ContainerStatus, Executor


def _k8s_pod_name(node_id: str) -> str:
    cleaned = re.sub(r"[^a-z0-9-]+", "-", node_id.lower()).strip("-")
    if cleaned.startswith("orch-"):
        cleaned = cleaned[5:]
    cleaned = cleaned[:48].strip("-") or "plugin"
    return f"orch-{cleaned}"


class KubernetesExecutor(Executor):
    """Executor that runs plugin containers as Pods via kubectl."""

    def __init__(
        self,
        namespace: str = "default",
        context: Optional[str] = None,
    ):
        self.namespace = namespace or "default"
        self.context = context

    def _base_cmd(self) -> List[str]:
        cmd = ["kubectl", "--namespace", self.namespace]
        if self.context:
            cmd.extend(["--context", self.context])
        return cmd

    def _container_dict(self, spec: ContainerSpec, container_name: str = "plugin") -> Dict[str, Any]:
        env_list = [{"name": k, "value": str(v)} for k, v in spec.env_vars.items()]
        ports_list = [{"containerPort": int(p)} for p in spec.ports.keys()]

        resources: Dict[str, Dict[str, str]] = {"requests": {}, "limits": {}}
        if spec.cpu:
            resources["requests"]["cpu"] = str(spec.cpu)
            resources["limits"]["cpu"] = str(spec.cpu)
        if spec.memory_mb:
            mem = f"{int(spec.memory_mb)}Mi"
            resources["requests"]["memory"] = mem
            resources["limits"]["memory"] = mem
        if spec.gpu:
            resources["limits"]["nvidia.com/gpu"] = str(spec.gpu)

        container: Dict[str, Any] = {
            "name": container_name,
            "image": spec.image,
            "env": env_list,
            "volumeMounts": [{"name": "dshm", "mountPath": "/dev/shm"}],
        }
        if ports_list:
            container["ports"] = ports_list
        if resources["requests"] or resources["limits"]:
            container["resources"] = resources
        return container

    def build_pod_manifest(self, spec: ContainerSpec) -> Dict[str, Any]:
        return self.build_pod_group_manifest(spec.node_id, [spec])

    def build_pod_group_manifest(self, group_id: str, specs: List[ContainerSpec]) -> Dict[str, Any]:
        pod_name = _k8s_pod_name(group_id)
        containers = [
            self._container_dict(spec, container_name=f"c{idx}-{_k8s_pod_name(spec.node_id)[5:25]}")
            for idx, spec in enumerate(specs)
        ]
        return {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "namespace": self.namespace,
                "labels": {
                    "app.kubernetes.io/managed-by": "exp-orchestrator",
                    "corelink.io/node-id": pod_name,
                },
            },
            "spec": {
                "restartPolicy": "Never",
                "containers": containers,
                "volumes": [
                    {
                        "name": "dshm",
                        "emptyDir": {"medium": "Memory"},
                    }
                ],
            },
        }

    async def start_pod_group(self, group_id: str, specs: List[ContainerSpec]) -> List[ContainerStatus]:
        """Launch multiple co-located containers in one Pod sharing /dev/shm."""
        manifest = self.build_pod_group_manifest(group_id, specs)
        pod_name = manifest["metadata"]["name"]
        cmd = [*self._base_cmd(), "apply", "-f", "-"]
        try:
            result = subprocess.run(
                cmd,
                input=json.dumps(manifest),
                capture_output=True,
                text=True,
                timeout=30,
            )
        except (subprocess.TimeoutExpired, FileNotFoundError) as exc:
            return [
                ContainerStatus(node_id=s.node_id, container_id="", status="failed", error=str(exc))
                for s in specs
            ]
        if result.returncode == 0:
            return [
                ContainerStatus(
                    node_id=s.node_id,
                    container_id=pod_name,
                    status="running",
                    host=f"{pod_name}.{self.namespace}.pod.cluster.local",
                )
                for s in specs
            ]
        err = result.stderr.strip() or result.stdout.strip()
        return [
            ContainerStatus(node_id=s.node_id, container_id="", status="failed", error=err)
            for s in specs
        ]

    async def start(self, spec: ContainerSpec) -> ContainerStatus:
        manifest = self.build_pod_manifest(spec)
        pod_name = manifest["metadata"]["name"]
        cmd = [*self._base_cmd(), "apply", "-f", "-"]
        try:
            result = subprocess.run(
                cmd,
                input=json.dumps(manifest),
                capture_output=True,
                text=True,
                timeout=30,
            )
        except (subprocess.TimeoutExpired, FileNotFoundError) as exc:
            return ContainerStatus(
                node_id=spec.node_id,
                container_id="",
                status="failed",
                error=f"kubectl apply failed: {exc}",
            )

        if result.returncode == 0:
            return ContainerStatus(
                node_id=spec.node_id,
                container_id=pod_name,
                status="running",
                host=f"{pod_name}.{self.namespace}.pod.cluster.local",
            )
        return ContainerStatus(
            node_id=spec.node_id,
            container_id="",
            status="failed",
            error=result.stderr.strip() or result.stdout.strip(),
        )

    async def stop(self, container_id: str) -> bool:
        cmd = [*self._base_cmd(), "delete", "pod", container_id, "--ignore-not-found=true"]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
            return result.returncode == 0
        except (subprocess.TimeoutExpired, FileNotFoundError):
            return False

    async def status(self, container_id: str) -> ContainerStatus:
        cmd = [*self._base_cmd(), "get", "pod", container_id, "-o", "json"]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        except (subprocess.TimeoutExpired, FileNotFoundError) as exc:
            return ContainerStatus(
                node_id="",
                container_id=container_id,
                status="unknown",
                error=str(exc),
            )

        if result.returncode != 0:
            return ContainerStatus(
                node_id="",
                container_id=container_id,
                status="unknown",
                error=result.stderr.strip(),
            )

        try:
            pod = json.loads(result.stdout)
            phase = pod.get("status", {}).get("phase", "Unknown")
        except json.JSONDecodeError:
            phase = "Unknown"

        phase_map = {
            "Running": "running",
            "Pending": "pending",
            "Succeeded": "exited",
            "Failed": "failed",
        }
        return ContainerStatus(
            node_id="",
            container_id=container_id,
            status=phase_map.get(phase, "unknown"),
            host=f"{container_id}.{self.namespace}.pod.cluster.local",
        )

    async def logs(self, container_id: str, tail: int = 100) -> str:
        cmd = [*self._base_cmd(), "logs", container_id, f"--tail={tail}"]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
            return result.stdout + result.stderr
        except (subprocess.TimeoutExpired, FileNotFoundError):
            return ""

    async def health_check(self) -> bool:
        cmd = [*self._base_cmd(), "version", "--request-timeout=5s"]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            return result.returncode == 0
        except (subprocess.TimeoutExpired, FileNotFoundError):
            return False
