"""Minimal JSON-over-HTTP transport shared by every client facade.

Round-robins the configured Node endpoints, attaches the bearer key,
and maps (status, code) pairs to typed exceptions. Wire serialization
lives in ``_wire``; error classification lives in ``errors.map_error``.
"""

from __future__ import annotations

import itertools
import threading
import time
from typing import Any, List, Optional

import httpx

from .errors import Unavailable, map_error


class Transport:
    def __init__(self, endpoints: List[str], api_key: str, timeout: float = 60.0):
        if not endpoints:
            raise ValueError("at least one endpoint is required")
        self._endpoints = [e.rstrip("/") for e in endpoints]
        self._api_key = api_key
        self._cycle = itertools.cycle(range(len(self._endpoints)))
        self._http = httpx.Client(timeout=timeout)
        # storage_node_id -> the configured endpoint that reported it on /health.
        self._node_identities: dict = {}
        self._identities_probed_at = 0.0
        self._identity_lock = threading.Lock()
        from .schema_registry import SchemaRegistry
        self.schema_registry = SchemaRegistry(self)

    def close(self) -> None:
        self._http.close()

    def _endpoint(self) -> str:
        return self._endpoints[next(self._cycle)]

    def endpoint_for_node(self, storage_node_id: str) -> str:
        """The configured endpoint whose ``GET /health`` reports
        ``storage_node_id`` — how a range owner maps to an address this
        client can reach — or ``""`` when none does (send anywhere; the
        Node forwards). Probes lazily, at most once per 30s."""
        if not storage_node_id:
            return ""
        with self._identity_lock:
            known = self._node_identities.get(storage_node_id)
            if known is not None:
                return known
            probed = self._identities_probed_at
            if probed and time.monotonic() - probed < 30.0:
                return ""
            for base in self._endpoints:
                try:
                    response = self._http.get(
                        base + "/health",
                        headers={"authorization": f"Bearer {self._api_key}",
                                 "accept": "application/json"},
                        timeout=5.0,
                    )
                except httpx.HTTPError:
                    continue  # unreachable: stays unmapped until the next probe
                if 200 <= response.status_code < 300:
                    body = _parse(response.content)
                    node = body.get("storage_node_id") if isinstance(body, dict) else None
                    if isinstance(node, str) and node:
                        self._node_identities[node] = base
            self._identities_probed_at = time.monotonic()
            return self._node_identities.get(storage_node_id, "")

    def _request(self, method: str, path: str, json_body: Optional[dict]) -> Any:
        url = self._endpoint() + path
        try:
            response = self._http.request(
                method,
                url,
                json=json_body,
                headers={
                    "authorization": f"Bearer {self._api_key}",
                    "accept": "application/json",
                },
            )
        except httpx.HTTPError as exc:
            raise Unavailable(0, None, f"Node unreachable: {exc}") from exc
        body = _parse(response.content)
        if 200 <= response.status_code < 300:
            return body
        raise map_error(response.status_code, body)

    def get(self, path: str) -> Any:
        return self._request("GET", path, None)

    def post(self, path: str, body: dict) -> Any:
        return self._request("POST", path, body)

    def post_on(self, base: str, path: str, body: dict) -> Any:
        url = (base or self._endpoint()) + path
        try:
            response = self._http.request(
                "POST",
                url,
                json=body,
                headers={
                    "authorization": f"Bearer {self._api_key}",
                    "accept": "application/json",
                },
            )
        except httpx.HTTPError as exc:
            raise Unavailable(0, None, f"Node unreachable: {exc}") from exc
        parsed = _parse(response.content)
        if 200 <= response.status_code < 300:
            return parsed
        raise map_error(response.status_code, parsed)


def _parse(content: bytes) -> Any:
    if not content:
        return None
    try:
        import json

        return json.loads(content)
    except ValueError:
        return None
