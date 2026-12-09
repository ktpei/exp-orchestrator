"""NATS broker provisioning for deployments.

Each deployment maps to a logical workspace (``workflow_<deploy_id>``) and a
subject prefix (``deploy.<deploy_id>``). Provisioning verifies the broker is
reachable; subjects themselves are ephemeral and require no server-side state
for the demo's pub/sub flow.

JetStream durability can be layered on later by creating a stream over
``deploy.<deploy_id>.>`` here — for now core NATS keeps the path short.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

import nats

_DEFAULT_TIMEOUT = 5.0


class BrokerAdminError(Exception):
    """Raised when provisioning/unprovisioning a deployment fails."""


@dataclass
class BrokerProvisionResult:
    workspace: str
    host: str
    port: int
    token: str
    subject_prefix: str


def _nats_host() -> str:
    """Host the backend uses to reach NATS itself (e.g. localhost)."""
    host = os.getenv("NATS_HOST")
    if not host:
        raise BrokerAdminError("NATS_HOST not set")
    return host


def _nats_public_host() -> str:
    """Host returned to plugins / sender / receiver. Defaults to NATS_HOST.

    When the backend runs on the host but plugins run in Docker, set
    NATS_PUBLIC_HOST=host.docker.internal so plugins can reach the same broker.
    """
    return os.getenv("NATS_PUBLIC_HOST") or _nats_host()


def _nats_port() -> int:
    return int(os.getenv("NATS_PORT", "4222"))


def _nats_token() -> str:
    return os.getenv("NATS_TOKEN", "")


def _nats_url() -> str:
    return f"nats://{_nats_host()}:{_nats_port()}"


async def _connect():
    token = _nats_token()
    try:
        return await nats.connect(
            _nats_url(),
            token=token or None,
            connect_timeout=_DEFAULT_TIMEOUT,
            allow_reconnect=False,
        )
    except Exception as e:
        raise BrokerAdminError(f"nats unreachable: {e}") from e


def _jetstream_enabled(flag: Optional[bool] = None) -> bool:
    if flag is not None:
        return flag
    return os.getenv("NATS_JETSTREAM", "").strip().lower() in ("1", "true", "yes")


async def provision_deployment(
    deploy_id: str,
    jetstream: Optional[bool] = None,
) -> BrokerProvisionResult:
    """Verify the broker is reachable and optionally create a JetStream stream.

    When JetStream is enabled, creates a WorkQueuePolicy stream
    ``workflow_<deploy_id>`` over ``deploy.<deploy_id>.>`` and
    ``workspace.<deploy_id>.>`` with a 1-hour TTL.
    """
    nc = await _connect()
    try:
        stream_name = f"workflow_{deploy_id}"
        if _jetstream_enabled(jetstream):
            from nats.js.api import RetentionPolicy, StreamConfig

            js = nc.jetstream()
            cfg = StreamConfig(
                name=stream_name,
                subjects=[f"deploy.{deploy_id}.>", f"workspace.{deploy_id}.>"],
                retention=RetentionPolicy.WORK_QUEUE,
                max_age=3600,
            )
            try:
                await js.add_stream(cfg)
            except Exception:
                await js.update_stream(cfg)
        return BrokerProvisionResult(
            workspace=stream_name,
            host=_nats_public_host(),
            port=_nats_port(),
            token=_nats_token(),
            subject_prefix=f"deploy.{deploy_id}",
        )
    finally:
        await nc.close()


async def get_jetstream_stats(deploy_id: str) -> dict:
    """Poll JetStream stream state and consumer lag for backpressure visibility."""
    if not os.getenv("NATS_HOST"):
        return {"enabled": False, "stream": f"workflow_{deploy_id}", "messages": 0, "consumers": []}
    nc = await _connect()
    stream_name = f"workflow_{deploy_id}"
    try:
        js = nc.jetstream()
        info = await js.stream_info(stream_name)
        consumers_info = await js.consumers_info(stream_name)
        return {
            "enabled": True,
            "stream": stream_name,
            "messages": info.state.messages,
            "bytes": info.state.bytes,
            "consumer_count": info.state.consumer_count,
            "consumers": [
                {
                    "name": c.name,
                    "num_pending": c.num_pending,
                    "num_ack_pending": c.num_ack_pending,
                }
                for c in consumers_info
            ],
        }
    except Exception as exc:
        return {"enabled": True, "stream": stream_name, "error": str(exc), "consumers": []}
    finally:
        await nc.close()


async def unprovision_deployment(
    deploy_id: str,
    jetstream: Optional[bool] = None,
) -> None:
    """Clean up per-deploy JetStream stream when enabled; no-op for core NATS."""
    if not _jetstream_enabled(jetstream) or not os.getenv("NATS_HOST"):
        return None
    nc = await _connect()
    try:
        js = nc.jetstream()
        try:
            await js.delete_stream(f"workflow_{deploy_id}")
        except Exception:
            pass
    finally:
        await nc.close()
