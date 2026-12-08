"""Minimal client for the Corelink server Admin API, used by the App Controller.

Only the calls the controller needs to provision and revoke per-instance
runtime identities (spec requirement S9):

    POST   /admin/workspaces          {name, owner}
    DELETE /admin/workspaces/{name}
    POST   /admin/apps                {name, owner, workspaces: [...]}  -> {token, ...}
    DELETE /admin/apps/{token}

The Admin secret stays in the controller. Error messages never include the
secret or any app token.
"""

from __future__ import annotations

import asyncio
import json
import os
import ssl
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


class AdminError(RuntimeError):
    def __init__(self, operation: str, status: Optional[int], detail: str = ""):
        self.operation = operation
        self.status = status
        super().__init__(f"{operation} failed" + (f" ({status})" if status else "")
                         + (f": {detail}" if detail else ""))


@dataclass
class AdminConfig:
    url: str                      # e.g. https://127.0.0.1:20012
    secret: str = field(repr=False)
    owner: str                    # existing Corelink user that owns created resources
    ca_file: Optional[str] = None

    @classmethod
    def from_env(cls, environ=None) -> Optional["AdminConfig"]:
        """CORELINK_ADMIN_URL / _SECRET / _OWNER; None when not all are set."""
        environ = os.environ if environ is None else environ
        url = environ.get("CORELINK_ADMIN_URL")
        secret = environ.get("CORELINK_ADMIN_SECRET")
        owner = environ.get("CORELINK_ADMIN_OWNER")
        if not (url and secret and owner):
            return None
        return cls(url=url.rstrip("/"), secret=secret, owner=owner,
                   ca_file=environ.get("CORELINK_ADMIN_CA_FILE")
                   or environ.get("CORELINK_CA_FILE") or None)


class AdminClient:
    def __init__(self, config: AdminConfig, timeout: float = 10.0):
        self.config = config
        self.timeout = timeout
        self._context = ssl.create_default_context(cafile=config.ca_file)

    # -- public API ---------------------------------------------------------

    async def create_workspace(self, name: str) -> None:
        await self._call("create workspace", "POST", "/admin/workspaces",
                         {"name": name, "owner": self.config.owner}, expect=(201,))

    async def delete_workspace(self, name: str) -> bool:
        """True if deleted, False if it was already gone."""
        status, _ = await self._call(
            "delete workspace", "DELETE",
            "/admin/workspaces/" + urllib.parse.quote(name, safe=""), expect=(204, 404))
        return status == 204

    async def create_app_token(self, name: str, workspaces: List[str],
                               description: str = "") -> str:
        """Create an app with grants on `workspaces`; returns the minted token."""
        _, body = await self._call(
            "create app token", "POST", "/admin/apps",
            {"name": name, "owner": self.config.owner,
             "workspaces": list(workspaces), "description": description},
            expect=(201,))
        token = (body or {}).get("token")
        if not isinstance(token, str) or not token:
            raise AdminError("create app token", 201, "response carried no token")
        return token

    async def revoke_app_token(self, token: str) -> bool:
        """True if revoked, False if it was already gone."""
        status, _ = await self._call(
            "revoke app token", "DELETE",
            "/admin/apps/" + urllib.parse.quote(token, safe=""), expect=(204, 404))
        return status == 204

    # -- transport ------------------------------------------------------------

    async def _call(self, operation: str, method: str, path: str,
                    body: Optional[Dict[str, Any]] = None, expect=(200,)):
        return await asyncio.to_thread(self._request, operation, method, path, body, expect)

    def _request(self, operation, method, path, body, expect):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Authorization": "Bearer " + self.config.secret}
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(self.config.url + path, data=data,
                                         method=method, headers=headers)
        try:
            response = urllib.request.urlopen(request, context=self._context,
                                              timeout=self.timeout)
        except urllib.error.HTTPError as error:
            response = error
        except (urllib.error.URLError, OSError) as error:
            raise AdminError(operation, None, type(error).__name__) from None
        with response:
            status = response.status
            raw = response.read()
        payload = None
        if raw:
            try:
                payload = json.loads(raw)
            except ValueError:
                payload = None
        if status not in expect:
            # Server error bodies carry names/reasons, never tokens we sent.
            detail = ""
            if isinstance(payload, dict):
                detail = str(payload.get("error") or payload.get("message") or "")
            raise AdminError(operation, status, detail)
        return status, payload
