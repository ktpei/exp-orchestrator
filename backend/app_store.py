"""SQLite persistence layer for the Corelink App Controller.

Implements the relational topology from the Corelink Plugin Flow architecture:
- plugins: registered PluginManifest catalog
- apps: deployed App instances & workspace bindings
- app_plugins: per-instance plugin state, live parameters, session & active/bypass flags
- app_events: timestamped lifecycle and control-plane audit trail
- runtime_containers: shared/dedicated container capacity tracking for multi-session reuse
"""

from __future__ import annotations

import datetime
import hashlib
import json
import os
import secrets
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from app_schemas import PluginManifest


def _utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def default_db_path() -> str:
    env_path = os.getenv("CORELINK_APP_DB_PATH")
    if env_path:
        return env_path
    state_dir = Path(__file__).resolve().parent / ".state"
    state_dir.mkdir(parents=True, exist_ok=True)
    return str(state_dir / "corelink_apps.db")


class AppStore:
    """Thread-safe SQLite store for plugin catalog, apps, sessions, and audit events."""

    def __init__(self, db_path: Optional[str] = None):
        self.db_path = db_path or default_db_path()
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.executescript(
                """
                CREATE TABLE IF NOT EXISTS plugins (
                    plugin_key TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    version TEXT NOT NULL,
                    image TEXT NOT NULL,
                    manifest_json TEXT NOT NULL,
                    owner_id TEXT NOT NULL DEFAULT 'anonymous',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS apps (
                    instance_id TEXT PRIMARY KEY,
                    template_name TEXT NOT NULL,
                    template_version TEXT NOT NULL,
                    owner_id TEXT NOT NULL DEFAULT 'anonymous',
                    status TEXT NOT NULL,
                    executor TEXT NOT NULL,
                    workspace TEXT NOT NULL,
                    session_id TEXT,
                    sharing_mode TEXT NOT NULL DEFAULT 'dedicated',
                    streams_json TEXT NOT NULL,
                    outputs_json TEXT NOT NULL,
                    containers_json TEXT NOT NULL,
                    errors_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS app_plugins (
                    instance_id TEXT NOT NULL,
                    alias TEXT NOT NULL,
                    plugin_key TEXT NOT NULL,
                    image TEXT NOT NULL,
                    status TEXT NOT NULL,
                    container_id TEXT,
                    cpu REAL NOT NULL,
                    memory_mib INTEGER NOT NULL,
                    parameters_json TEXT NOT NULL,
                    announced_params_json TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 1,
                    is_shared INTEGER NOT NULL DEFAULT 0,
                    session_id TEXT,
                    env_json TEXT NOT NULL,
                    messages_in INTEGER NOT NULL DEFAULT 0,
                    messages_out INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (instance_id, alias),
                    FOREIGN KEY (instance_id) REFERENCES apps(instance_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS runtime_containers (
                    container_id TEXT PRIMARY KEY,
                    plugin_key TEXT NOT NULL,
                    image TEXT NOT NULL,
                    executor TEXT NOT NULL,
                    max_sessions INTEGER NOT NULL DEFAULT 1,
                    active_sessions INTEGER NOT NULL DEFAULT 1,
                    cpu REAL NOT NULL,
                    memory_mib INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    control_subject TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS app_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    instance_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    level TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    message TEXT NOT NULL,
                    details_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    username TEXT NOT NULL UNIQUE,
                    role TEXT NOT NULL DEFAULT 'user',
                    token_hash TEXT NOT NULL UNIQUE,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS app_acl (
                    instance_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    permission TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (instance_id, user_id),
                    FOREIGN KEY (instance_id) REFERENCES apps(instance_id) ON DELETE CASCADE
                );
                """
            )
            self._conn.commit()
            for tbl, col, ddl in (
                ("runtime_containers", "control_subject", "TEXT NOT NULL DEFAULT ''"),
                ("plugins", "owner_id", "TEXT NOT NULL DEFAULT 'anonymous'"),
                ("apps", "owner_id", "TEXT NOT NULL DEFAULT 'anonymous'"),
            ):
                cols = {
                    r["name"]
                    for r in self._conn.execute(f"PRAGMA table_info({tbl})").fetchall()
                }
                if col not in cols:
                    self._conn.execute(f"ALTER TABLE {tbl} ADD COLUMN {col} {ddl}")
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------
    # Plugin Catalog
    # ------------------------------------------------------------------

    def get_plugin(self, key: str) -> Optional[PluginManifest]:
        with self._lock:
            row = self._conn.execute(
                "SELECT manifest_json FROM plugins WHERE plugin_key = ?", (key,)
            ).fetchone()
            if not row:
                return None
            return PluginManifest.model_validate_json(row["manifest_json"])

    def save_plugin(self, manifest: PluginManifest, owner_id: str = "anonymous") -> str:
        key = f"{manifest.name}@{manifest.version}"
        now = _utc_now()
        payload = manifest.model_dump_json(by_alias=True)
        with self._lock:
            existing = self._conn.execute(
                "SELECT created_at FROM plugins WHERE plugin_key = ?", (key,)
            ).fetchone()
            created_at = existing["created_at"] if existing else now
            self._conn.execute(
                """
                INSERT OR REPLACE INTO plugins
                    (plugin_key, name, version, image, manifest_json, owner_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (key, manifest.name, manifest.version, manifest.image, payload, owner_id, created_at, now),
            )
            self._conn.commit()
        return key

    def list_plugins(self) -> Dict[str, PluginManifest]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT plugin_key, manifest_json FROM plugins ORDER BY plugin_key"
            ).fetchall()
            return {
                r["plugin_key"]: PluginManifest.model_validate_json(r["manifest_json"])
                for r in rows
            }

    # ------------------------------------------------------------------
    # Runtime Container Capacity (Multi-session sharing)
    # ------------------------------------------------------------------

    def find_available_shared_container(
        self, plugin_key: str, executor: str
    ) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM runtime_containers
                WHERE plugin_key = ?
                  AND executor = ?
                  AND status IN ('running', 'ready', 'simulated')
                  AND active_sessions < max_sessions
                ORDER BY active_sessions ASC, created_at ASC
                LIMIT 1
                """,
                (plugin_key, executor),
            ).fetchone()
            return dict(row) if row else None

    def register_container(
        self,
        *,
        container_id: str,
        plugin_key: str,
        image: str,
        executor: str,
        max_sessions: int,
        cpu: float,
        memory_mib: int,
        status: str,
        control_subject: str = "",
    ) -> None:
        now = _utc_now()
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO runtime_containers
                    (container_id, plugin_key, image, executor, max_sessions,
                     active_sessions, cpu, memory_mib, status, control_subject, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?)
                """,
                (
                    container_id,
                    plugin_key,
                    image,
                    executor,
                    max_sessions,
                    cpu,
                    memory_mib,
                    status,
                    control_subject,
                    now,
                    now,
                ),
            )
            self._conn.commit()

    def increment_container_sessions(self, container_id: str) -> None:
        now = _utc_now()
        with self._lock:
            self._conn.execute(
                """
                UPDATE runtime_containers
                SET active_sessions = active_sessions + 1, updated_at = ?
                WHERE container_id = ?
                """,
                (now, container_id),
            )
            self._conn.commit()

    def release_container_session(self, container_id: str) -> int:
        """Decrement active_sessions and return remaining sessions (>= 0)."""
        now = _utc_now()
        with self._lock:
            row = self._conn.execute(
                "SELECT active_sessions FROM runtime_containers WHERE container_id = ?",
                (container_id,),
            ).fetchone()
            if not row:
                return 0
            remaining = max(0, int(row["active_sessions"]) - 1)
            if remaining == 0:
                self._conn.execute(
                    "UPDATE runtime_containers SET active_sessions = 0, status = 'stopped', updated_at = ? WHERE container_id = ?",
                    (now, container_id),
                )
            else:
                self._conn.execute(
                    "UPDATE runtime_containers SET active_sessions = ?, updated_at = ? WHERE container_id = ?",
                    (remaining, now, container_id),
                )
            self._conn.commit()
            return remaining

    def list_runtime_containers(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM runtime_containers ORDER BY created_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Apps & App-Plugins
    # ------------------------------------------------------------------

    def save_app(self, record: Dict[str, Any]) -> None:
        now = record.get("updated_at") or _utc_now()
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO apps
                    (instance_id, template_name, template_version, owner_id, status, executor,
                     workspace, session_id, sharing_mode, streams_json, outputs_json,
                     containers_json, errors_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record["instance_id"],
                    record["template_name"],
                    record["template_version"],
                    record.get("owner_id", "anonymous"),
                    record["status"],
                    record["executor"],
                    record["workspace"],
                    record.get("session_id"),
                    record.get("sharing_mode", "dedicated"),
                    json.dumps(record.get("streams", {})),
                    json.dumps(record.get("outputs", {})),
                    json.dumps(record.get("containers", [])),
                    json.dumps(record.get("errors", [])),
                    record["created_at"],
                    now,
                ),
            )

            self._conn.execute(
                "DELETE FROM app_plugins WHERE instance_id = ?",
                (record["instance_id"],),
            )
            for alias, p in record.get("plugins", {}).items():
                self._conn.execute(
                    """
                    INSERT INTO app_plugins
                        (instance_id, alias, plugin_key, image, status, container_id,
                         cpu, memory_mib, parameters_json, announced_params_json,
                         is_active, is_shared, session_id, env_json, messages_in,
                         messages_out, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record["instance_id"],
                        alias,
                        p.get("plugin_key", ""),
                        p["image"],
                        p["status"],
                        p.get("container_id"),
                        p["cpu"],
                        p["memoryMiB"],
                        json.dumps(p.get("parameters", {})),
                        json.dumps(p.get("announced_parameters", {})),
                        1 if p.get("is_active", True) else 0,
                        1 if p.get("is_shared", False) else 0,
                        p.get("session_id"),
                        json.dumps(p.get("env", {})),
                        p.get("messages_in", 0),
                        p.get("messages_out", 0),
                        now,
                    ),
                )
            self._conn.commit()

    def _hydrate_app(self, row: sqlite3.Row) -> Dict[str, Any]:
        plugin_rows = self._conn.execute(
            "SELECT * FROM app_plugins WHERE instance_id = ? ORDER BY alias",
            (row["instance_id"],),
        ).fetchall()
        plugins: Dict[str, Any] = {}
        for pr in plugin_rows:
            plugins[pr["alias"]] = {
                "plugin_key": pr["plugin_key"],
                "image": pr["image"],
                "status": pr["status"],
                "container_id": pr["container_id"],
                "cpu": pr["cpu"],
                "memoryMiB": pr["memory_mib"],
                "parameters": json.loads(pr["parameters_json"]),
                "announced_parameters": json.loads(pr["announced_params_json"]),
                "is_active": bool(pr["is_active"]),
                "is_shared": bool(pr["is_shared"]),
                "session_id": pr["session_id"],
                "env": json.loads(pr["env_json"]),
                "messages_in": pr["messages_in"],
                "messages_out": pr["messages_out"],
            }
        return {
            "instance_id": row["instance_id"],
            "template_name": row["template_name"],
            "template_version": row["template_version"],
            "owner_id": row["owner_id"],
            "status": row["status"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "executor": row["executor"],
            "workspace": row["workspace"],
            "session_id": row["session_id"],
            "sharing_mode": row["sharing_mode"],
            "plugins": plugins,
            "streams": json.loads(row["streams_json"]),
            "outputs": json.loads(row["outputs_json"]),
            "containers": json.loads(row["containers_json"]),
            "errors": json.loads(row["errors_json"]),
        }

    def get_app(self, instance_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM apps WHERE instance_id = ?", (instance_id,)
            ).fetchone()
            return self._hydrate_app(row) if row else None

    def list_apps(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM apps ORDER BY created_at DESC"
            ).fetchall()
            return [self._hydrate_app(r) for r in rows]

    def delete_app(self, instance_id: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM app_acl WHERE instance_id = ?", (instance_id,))
            self._conn.execute("DELETE FROM app_plugins WHERE instance_id = ?", (instance_id,))
            self._conn.execute("DELETE FROM apps WHERE instance_id = ?", (instance_id,))
            self._conn.commit()

    def update_plugin_parameters(
        self, instance_id: str, alias: str, parameters: Dict[str, Any]
    ) -> None:
        now = _utc_now()
        with self._lock:
            self._conn.execute(
                """
                UPDATE app_plugins
                SET parameters_json = ?, updated_at = ?
                WHERE instance_id = ? AND alias = ?
                """,
                (json.dumps(parameters), now, instance_id, alias),
            )
            self._conn.execute(
                "UPDATE apps SET updated_at = ? WHERE instance_id = ?",
                (now, instance_id),
            )
            self._conn.commit()

    def update_announced_parameters(
        self, instance_id: str, alias: str, announced: Dict[str, Any]
    ) -> None:
        now = _utc_now()
        with self._lock:
            self._conn.execute(
                """
                UPDATE app_plugins
                SET announced_params_json = ?, updated_at = ?
                WHERE instance_id = ? AND alias = ?
                """,
                (json.dumps(announced), now, instance_id, alias),
            )
            self._conn.commit()

    def update_plugin_active(self, instance_id: str, alias: str, is_active: bool) -> None:
        now = _utc_now()
        with self._lock:
            self._conn.execute(
                """
                UPDATE app_plugins
                SET is_active = ?, updated_at = ?
                WHERE instance_id = ? AND alias = ?
                """,
                (1 if is_active else 0, now, instance_id, alias),
            )
            self._conn.execute(
                "UPDATE apps SET updated_at = ? WHERE instance_id = ?",
                (now, instance_id),
            )
            self._conn.commit()

    # ------------------------------------------------------------------
    # Audit Events
    # ------------------------------------------------------------------

    def add_event(
        self,
        instance_id: str,
        event_type: str,
        message: str,
        level: str = "INFO",
        details: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        ts = _utc_now()
        details_obj = details or {}
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO app_events (instance_id, timestamp, level, event_type, message, details_json)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (instance_id, ts, level, event_type, message, json.dumps(details_obj)),
            )
            self._conn.commit()
            return {
                "id": cur.lastrowid,
                "instance_id": instance_id,
                "timestamp": ts,
                "level": level,
                "event_type": event_type,
                "message": message,
                "details": details_obj,
            }

    def list_events(self, instance_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM app_events WHERE instance_id = ? ORDER BY id ASC",
                (instance_id,),
            ).fetchall()
            return [
                {
                    "id": r["id"],
                    "instance_id": r["instance_id"],
                    "timestamp": r["timestamp"],
                    "level": r["level"],
                    "event_type": r["event_type"],
                    "message": r["message"],
                    "details": json.loads(r["details_json"]),
                }
                for r in rows
            ]

    # ------------------------------------------------------------------
    # Users & ACL (Diagram Pages 5 & 6)
    # ------------------------------------------------------------------

    @staticmethod
    def _hash_token(raw_token: str) -> str:
        return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()

    def create_user(self, username: str, role: str = "user") -> Dict[str, Any]:
        user_id = f"usr-{uuid.uuid4().hex[:8]}"
        raw_token = f"cl_{secrets.token_urlsafe(24)}"
        token_hash = self._hash_token(raw_token)
        now = _utc_now()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO users (user_id, username, role, token_hash, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (user_id, username, role, token_hash, now),
            )
            self._conn.commit()
        return {
            "user_id": user_id,
            "username": username,
            "role": role,
            "token": raw_token,
            "created_at": now,
        }

    def get_user_by_token(self, raw_token: str) -> Optional[Dict[str, Any]]:
        token_hash = self._hash_token(raw_token)
        with self._lock:
            row = self._conn.execute(
                "SELECT user_id, username, role, created_at FROM users WHERE token_hash = ?",
                (token_hash,),
            ).fetchone()
            return dict(row) if row else None

    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT user_id, username, role, created_at FROM users WHERE user_id = ? OR username = ?",
                (user_id, user_id),
            ).fetchone()
            return dict(row) if row else None

    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT user_id, username, role, created_at FROM users ORDER BY created_at ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def set_app_acl(self, instance_id: str, user_id: str, permission: str) -> Dict[str, Any]:
        now = _utc_now()
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO app_acl (instance_id, user_id, permission, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (instance_id, user_id, permission, now),
            )
            self._conn.commit()
        return {"instance_id": instance_id, "user_id": user_id, "permission": permission, "created_at": now}

    def get_app_acl(self, instance_id: str, user_id: str) -> Optional[str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT permission FROM app_acl WHERE instance_id = ? AND user_id = ?",
                (instance_id, user_id),
            ).fetchone()
            return row["permission"] if row else None

    def list_app_acl(self, instance_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT instance_id, user_id, permission, created_at FROM app_acl WHERE instance_id = ? ORDER BY created_at ASC",
                (instance_id,),
            ).fetchall()
            return [dict(r) for r in rows]
