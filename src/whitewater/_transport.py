"""Minimal JSON-over-HTTP transport shared by every client facade.

Round-robins the configured Node endpoints, attaches the bearer key,
and maps (status, code) pairs to typed exceptions. Wire serialization
lives in ``_wire``; error classification lives in ``errors.map_error``.
"""

from __future__ import annotations

import asyncio
import itertools
import os
import ssl
import threading
import time
from pathlib import Path
from typing import Any, List, Optional, Tuple, Union

import httpx

from ._wire import FRAMES_MEDIA_TYPE
from .errors import Unavailable, map_error


def build_tls_verify(
    tls_ca_pem: Optional[Union[str, bytes]] = None,
    tls_ca_cert_path: Optional[Union[str, os.PathLike]] = None,
) -> Union[bool, ssl.SSLContext]:
    if tls_ca_pem is None and tls_ca_cert_path is None:
        return True
    if tls_ca_pem is not None:
        text = tls_ca_pem.decode("utf-8") if isinstance(tls_ca_pem, bytes) else tls_ca_pem
    else:
        p = Path(tls_ca_cert_path)  # type: ignore[arg-type]
        if not p.is_file():
            raise ValueError(f"TLS CA certificate file not found: {p}")
        text = p.read_text("utf-8")
    if not text.strip():
        raise ValueError("TLS CA PEM must not be blank")
    try:
        return ssl.create_default_context(cadata=text)
    except ssl.SSLError as exc:
        raise ValueError(f"invalid TLS CA PEM: {exc}") from exc


class Transport:
    def __init__(
        self,
        endpoints: List[str],
        api_key: str,
        timeout: float = 60.0,
        tls_ca_pem: Optional[Union[str, bytes]] = None,
        tls_ca_cert_path: Optional[Union[str, os.PathLike]] = None,
    ):
        if not endpoints:
            raise ValueError("at least one endpoint is required")
        self._endpoints = [e.rstrip("/") for e in endpoints]
        self._api_key = api_key
        self._cycle = itertools.cycle(range(len(self._endpoints)))
        verify = build_tls_verify(tls_ca_pem, tls_ca_cert_path)
        self._http = httpx.Client(timeout=timeout, verify=verify)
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


    def post_frames_on(self, base: str, path: str, body: bytes) -> Tuple[bytes, str, int]:
        url = (base or self._endpoint()) + path
        try:
            response = self._http.request(
                "POST",
                url,
                content=body,
                headers={
                    "authorization": f"Bearer {self._api_key}",
                    "content-type": FRAMES_MEDIA_TYPE,
                    "accept": FRAMES_MEDIA_TYPE,
                },
            )
        except httpx.HTTPError as exc:
            raise Unavailable(0, None, f"Node unreachable: {exc}") from exc
        if 200 <= response.status_code < 300:
            raw_epoch = response.headers.get("x-whitewater-route-epoch", "").strip()
            try:
                route_epoch = int(raw_epoch) if raw_epoch else 0
            except ValueError:
                route_epoch = 0
            return response.content, response.headers.get("content-type", ""), route_epoch
        raise map_error(response.status_code, _parse(response.content))


def _parse(content: bytes) -> Any:
    if not content:
        return None
    try:
        import json

        return json.loads(content)
    except ValueError:
        return None


class AsyncTransport:
    """Native asyncio HTTP(S) transport built on ``httpx.AsyncClient``."""

    def __init__(
        self,
        endpoints: List[str],
        api_key: str,
        timeout: float = 60.0,
        tls_ca_pem: Optional[Union[str, bytes]] = None,
        tls_ca_cert_path: Optional[Union[str, os.PathLike]] = None,
    ):
        if not endpoints:
            raise ValueError("at least one endpoint is required")
        self._endpoints = [e.rstrip("/") for e in endpoints]
        self._api_key = api_key
        self._cycle = itertools.cycle(range(len(self._endpoints)))
        verify = build_tls_verify(tls_ca_pem, tls_ca_cert_path)
        self._http = httpx.AsyncClient(timeout=timeout, verify=verify)
        self._node_identities: dict = {}
        self._identities_probed_at = 0.0
        self._identity_lock = asyncio.Lock()

    async def aclose(self) -> None:
        await self._http.aclose()

    def _endpoint(self) -> str:
        return self._endpoints[next(self._cycle)]

    async def endpoint_for_node(self, storage_node_id: str) -> str:
        if not storage_node_id:
            return ""
        async with self._identity_lock:
            known = self._node_identities.get(storage_node_id)
            if known is not None:
                return known
            if self._identities_probed_at and time.monotonic() - self._identities_probed_at < 30.0:
                return ""
            for base in self._endpoints:
                try:
                    response = await self._http.get(
                        base + "/health",
                        headers={
                            "authorization": f"Bearer {self._api_key}",
                            "accept": "application/json",
                        },
                        timeout=5.0,
                    )
                except httpx.HTTPError:
                    continue
                if 200 <= response.status_code < 300:
                    body = _parse(response.content)
                    node = body.get("storage_node_id") if isinstance(body, dict) else None
                    if isinstance(node, str) and node:
                        self._node_identities[node] = base
            self._identities_probed_at = time.monotonic()
            return self._node_identities.get(storage_node_id, "")

    async def get(self, path: str) -> Any:
        return await self._request("GET", self._endpoint(), path, None)

    async def post(self, path: str, body: dict) -> Any:
        return await self._request("POST", self._endpoint(), path, body)

    async def post_on(self, base: str, path: str, body: dict) -> Any:
        return await self._request("POST", base or self._endpoint(), path, body)

    async def _request(self, method: str, base: str, path: str, json_body: Optional[dict]) -> Any:
        try:
            response = await self._http.request(
                method,
                base + path,
                json=json_body,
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

    async def post_frames_on(self, base: str, path: str, body: bytes) -> Tuple[bytes, str, int]:
        url = (base or self._endpoint()) + path
        try:
            response = await self._http.request(
                "POST",
                url,
                content=body,
                headers={
                    "authorization": f"Bearer {self._api_key}",
                    "content-type": FRAMES_MEDIA_TYPE,
                    "accept": FRAMES_MEDIA_TYPE,
                },
            )
        except httpx.HTTPError as exc:
            raise Unavailable(0, None, f"Node unreachable: {exc}") from exc
        if 200 <= response.status_code < 300:
            raw_epoch = response.headers.get("x-whitewater-route-epoch", "").strip()
            try:
                route_epoch = int(raw_epoch) if raw_epoch else 0
            except ValueError:
                route_epoch = 0
            return response.content, response.headers.get("content-type", ""), route_epoch
        raise map_error(response.status_code, _parse(response.content))
