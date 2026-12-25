"""Native asyncio Whitewater client built on ``httpx.AsyncClient``."""

from __future__ import annotations

import json
import os
import uuid
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple, Union

from . import _wire
from ._transport import AsyncTransport
from .client import _dotted, _key_token, _resource
from .codecs import Codec, utf8 as utf8_codec
from .errors import Refused, Unavailable
from .models import (
    DEFAULT_MAX_PAGE_SIZE,
    AppendBatchResult,
    AppendResult,
    ControlExecution,
    Cursor,
    MutationResult,
    ReaderPage,
    ReaderSession,
    Record,
    StoreValue,
    TemporaryFetchPage,
)


class AsyncWriterSessionClient:
    """Async named-Writer session with binary FSA1/FSB1 default and route-epoch refresh."""

    def __init__(
        self,
        transport: AsyncTransport,
        writer: str,
        session_epoch: int,
        *,
        compression: bool = False,
        binary_appends: bool = True,
    ):
        self._transport = transport
        self._writer = writer
        self._session_epoch = session_epoch
        self._compression = compression
        self._binary_appends = binary_appends
        self._route_epoch: int = 0
        self._routes: List[Tuple[Optional[bytes], str]] = []

    @property
    def session_epoch(self) -> int:
        return self._session_epoch

    @property
    def route_epoch(self) -> int:
        return self._route_epoch

    def use_compression(self, enabled: bool = True) -> "AsyncWriterSessionClient":
        c = AsyncWriterSessionClient(
            self._transport,
            self._writer,
            self._session_epoch,
            compression=enabled,
            binary_appends=self._binary_appends,
        )
        c._route_epoch = self._route_epoch
        c._routes = list(self._routes)
        return c

    def use_binary(self, enabled: bool = True) -> "AsyncWriterSessionClient":
        c = AsyncWriterSessionClient(
            self._transport,
            self._writer,
            self._session_epoch,
            compression=self._compression,
            binary_appends=enabled,
        )
        c._route_epoch = self._route_epoch
        c._routes = list(self._routes)
        return c

    def use_json(self, enabled: bool = True) -> "AsyncWriterSessionClient":
        return self.use_binary(not enabled)

    async def refresh_routes(self) -> int:
        raw = await self._transport.post("/v1/writers/routes", {"writer": self._writer})
        if isinstance(raw, dict):
            epoch = int(raw.get("route_epoch") or 0)
            arr = raw.get("range_routes") or raw.get("routes") or []
            if arr:
                entries: List[Tuple[Optional[bytes], str]] = []
                for item in arr:
                    if not isinstance(item, dict):
                        continue
                    end_hex = item.get("end_exclusive")
                    end_bytes = (
                        bytes.fromhex(end_hex)
                        if isinstance(end_hex, str) and len(end_hex) == 32
                        else None
                    )
                    owner_base = await self._transport.endpoint_for_node(
                        str(item.get("owner") or "")
                    )
                    entries.append((end_bytes, owner_base))
                self._route_epoch = epoch
                self._routes = entries
        return self._route_epoch

    def _select_route_index(self, key: Optional[bytes]) -> int:
        if len(self._routes) <= 1 or not key:
            return 0
        tok = _key_token(key)
        for idx, (end_bytes, _) in enumerate(self._routes):
            if end_bytes is None or tok < end_bytes:
                return idx
        return len(self._routes) - 1

    async def append(
        self,
        key: Optional[bytes],
        payload: bytes,
        *,
        request_id: Optional[uuid.UUID] = None,
        event_time_ns: Optional[int] = None,
        metadata: Optional[Dict[str, bytes]] = None,
    ) -> AppendResult:
        body = _wire.append_request(
            request_id or uuid.uuid4(),
            self._writer,
            self._session_epoch,
            key,
            payload,
            event_time_ns,
            metadata or {},
        )
        if self._compression:
            body["use_compression"] = True
        return _wire.append_result(await self._transport.post("/v1/writers/append", body))

    async def append_batch(self, records: List[dict]) -> AppendBatchResult:
        routes = self._routes
        cached_epoch = self._route_epoch
        if len(routes) > 1 and len(records) > 1:
            idx_buckets: List[List[int]] = [[] for _ in routes]
            rec_buckets: List[List[dict]] = [[] for _ in routes]
            for i, r in enumerate(records):
                r_idx = self._select_route_index(r.get("key"))
                idx_buckets[r_idx].append(i)
                rec_buckets[r_idx].append(r)
            if sum(1 for b in rec_buckets if b) > 1:
                ordered: List[Optional[AppendResult]] = [None] * len(records)
                last_fb = _wire.feedback({})
                for r_idx, sub_records in enumerate(rec_buckets):
                    if not sub_records:
                        continue
                    sub = await self._send_sub_batch(routes[r_idx][1], sub_records, cached_epoch)
                    last_fb = sub.feedback
                    for j, orig_idx in enumerate(idx_buckets[r_idx]):
                        ordered[orig_idx] = sub.results[j]
                return AppendBatchResult(results=ordered, feedback=last_fb)  # type: ignore[arg-type]
        target = (
            routes[self._select_route_index(records[0].get("key"))][1]
            if routes and records
            else ""
        )
        return await self._send_sub_batch(target, records, cached_epoch)

    async def _send_sub_batch(
        self, target: str, records: List[dict], cached_epoch: int
    ) -> AppendBatchResult:
        prepared = [
            {
                "request_id": r.get("request_id") or uuid.uuid4(),
                "key": r.get("key"),
                "payload": r["payload"],
                "event_time_ns": r.get("event_time_ns"),
                "metadata": r.get("metadata") or {},
            }
            for r in records
        ]
        if self._binary_appends:
            page = _wire.encode_append_frame_page(
                self._writer, self._session_epoch, self._compression, prepared
            )
            if page is not None:
                if target:
                    try:
                        raw, _ct, route_epoch = await self._transport.post_frames_on(
                            target, "/v1/writers/append-batch", page
                        )
                    except Unavailable:
                        raw, _ct, route_epoch = await self._transport.post_frames_on(
                            "", "/v1/writers/append-batch", page
                        )
                else:
                    raw, _ct, route_epoch = await self._transport.post_frames_on(
                        "", "/v1/writers/append-batch", page
                    )
                if len(raw) >= 4 and raw[:4] == b"FSB1":
                    results, fb = _wire.decode_batch_response_frames(raw, route_epoch)
                else:
                    response = json.loads(raw) if raw else {}
                    fb = _wire.feedback(response.get("feedback"))
                    results = [_wire.append_result(item) for item in response.get("results") or []]
                if fb.route_epoch > 0 and cached_epoch > 0 and fb.route_epoch != cached_epoch:
                    try:
                        await self.refresh_routes()
                    except Exception:
                        pass
                return AppendBatchResult(results=results, feedback=fb)
        body = {
            "records": [
                _wire.append_request(
                    r["request_id"],
                    self._writer,
                    self._session_epoch,
                    r["key"],
                    r["payload"],
                    r["event_time_ns"],
                    r["metadata"],
                )
                for r in prepared
            ]
        }
        if self._compression:
            for record in body["records"]:
                record["use_compression"] = True
        if target:
            try:
                response = await self._transport.post_on(target, "/v1/writers/append-batch", body)
            except Unavailable:
                response = await self._transport.post("/v1/writers/append-batch", body)
        else:
            response = await self._transport.post("/v1/writers/append-batch", body)
        fb = _wire.feedback(response.get("feedback"))
        if fb.route_epoch > 0 and cached_epoch > 0 and fb.route_epoch != cached_epoch:
            try:
                await self.refresh_routes()
            except Exception:
                pass
        return AppendBatchResult(
            results=[_wire.append_result(item) for item in response.get("results") or []],
            feedback=fb,
        )


class AsyncReaderSessionClient:
    """Async named-Reader session: open/fetch/ack/close with durable resume."""

    def __init__(self, transport: AsyncTransport, reader: str):
        self._transport = transport
        self._reader = reader

    async def open(
        self, capacity: int = DEFAULT_MAX_PAGE_SIZE, request_id: Optional[uuid.UUID] = None
    ) -> ReaderSession:
        return _wire.reader_session(
            await self._transport.post(
                "/v1/readers/open",
                {
                    "request_id": str(request_id or uuid.uuid4()),
                    "reader": self._reader,
                    "capacity": capacity,
                },
            )
        )

    async def fetch(
        self,
        session: ReaderSession,
        limit: Optional[int] = None,
        request_id: Optional[uuid.UUID] = None,
    ) -> ReaderPage:
        body: Dict[str, Any] = {
            "request_id": str(request_id or uuid.uuid4()),
            "reader": self._reader,
            "session_epoch": session.session_epoch,
        }
        if limit is not None:
            body["limit"] = limit
        return _wire.reader_page(await self._transport.post("/v1/readers/fetch", body))

    async def ack(
        self,
        session: ReaderSession,
        cursor: Cursor,
        request_id: Optional[uuid.UUID] = None,
    ) -> ReaderSession:
        return _wire.reader_session(
            await self._transport.post(
                "/v1/readers/ack",
                {
                    "request_id": str(request_id or uuid.uuid4()),
                    "reader": self._reader,
                    "session_epoch": session.session_epoch,
                    "cursor": str(cursor),
                },
            )
        )

    async def close(
        self, session: ReaderSession, request_id: Optional[uuid.UUID] = None
    ) -> ReaderSession:
        return _wire.reader_session(
            await self._transport.post(
                "/v1/readers/close",
                {
                    "request_id": str(request_id or uuid.uuid4()),
                    "reader": self._reader,
                    "session_epoch": session.session_epoch,
                },
            )
        )


class AsyncFeedWriter:
    """Typed async Feed Writer supporting ``async with``."""

    def __init__(self, session: AsyncWriterSessionClient, key_codec: Codec, value_codec: Codec):
        self._session = session
        self._key_codec = key_codec
        self._value_codec = value_codec

    @property
    def raw(self) -> AsyncWriterSessionClient:
        return self._session

    async def append(
        self,
        key: Any,
        value: Any,
        *,
        request_id: Optional[uuid.UUID] = None,
        event_time_ns: Optional[int] = None,
        metadata: Optional[Dict[str, bytes]] = None,
    ) -> AppendResult:
        kb = None if key is None else self._key_codec.encode(key)
        vb = self._value_codec.encode(value)
        return await self._session.append(
            kb, vb, request_id=request_id, event_time_ns=event_time_ns, metadata=metadata
        )

    async def append_batch(self, items: List[Tuple[Any, Any]]) -> AppendBatchResult:
        records = [
            {
                "key": None if k is None else self._key_codec.encode(k),
                "payload": self._value_codec.encode(v),
            }
            for k, v in items
        ]
        return await self._session.append_batch(records)

    async def __aenter__(self) -> "AsyncFeedWriter":
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None


class AsyncFeedReader:
    """Typed async durable Feed Reader supporting ``async with`` and ``async for``."""

    def __init__(
        self,
        client: AsyncReaderSessionClient,
        session: ReaderSession,
        key_codec: Codec,
        value_codec: Codec,
        default_limit: int = DEFAULT_MAX_PAGE_SIZE,
    ):
        self._client = client
        self._session = session
        self._key_codec = key_codec
        self._value_codec = value_codec
        self._default_limit = default_limit

    @property
    def session(self) -> ReaderSession:
        return self._session

    async def fetch(
        self, limit: Optional[int] = None
    ) -> Tuple[List[Tuple[Any, Any, Record]], Optional[Cursor]]:
        page = await self._client.fetch(self._session, limit=limit or self._default_limit)
        decoded = [
            (
                None if not rec.key else self._key_codec.decode(rec.key),
                self._value_codec.decode(rec.payload),
                rec,
            )
            for rec in page.records
        ]
        return decoded, page.delivered_cursor

    async def ack(self, cursor: Cursor) -> ReaderSession:
        self._session = await self._client.ack(self._session, cursor)
        return self._session

    async def fetch_and_ack(self, limit: Optional[int] = None) -> List[Tuple[Any, Any, Record]]:
        items, cursor = await self.fetch(limit=limit)
        if cursor is not None and items:
            await self.ack(cursor)
        return items

    async def pages(
        self, limit: Optional[int] = None
    ) -> AsyncIterator[List[Tuple[Any, Any, Record]]]:
        while True:
            items, cursor = await self.fetch(limit=limit)
            if not items:
                break
            yield items
            if cursor is not None:
                await self.ack(cursor)

    async def close(self) -> ReaderSession:
        self._session = await self._client.close(self._session)
        return self._session

    async def __aenter__(self) -> "AsyncFeedReader":
        return self

    async def __aexit__(self, *args: Any) -> None:
        try:
            await self.close()
        except Exception:
            pass


class AsyncFeed:
    """Async Feed handle bound to key and value codecs."""

    def __init__(
        self,
        client: "AsyncWhitewaterClient",
        domain: str,
        name: str,
        key_codec: Codec,
        value_codec: Codec,
    ):
        self._client = client
        self._domain = domain
        self._name = f"{domain}.{name}" if not name.startswith(domain + ".") else name
        self._key_codec = key_codec
        self._value_codec = value_codec

    @property
    def name(self) -> str:
        return self._name

    async def ensure(self) -> "AsyncFeed":
        try:
            await self._client.wcl(f"CREATE DOMAIN {self._domain}")
        except Refused as exc:
            if not exc.is_already_exists:
                raise
        try:
            await self._client.wcl(f"CREATE FEED {self._name}")
        except Refused as exc:
            if not exc.is_already_exists:
                raise
        return self

    async def writer(self, name: str) -> AsyncFeedWriter:
        await self.ensure()
        full = f"{self._domain}.{_resource(name)}"
        try:
            await self._client.wcl(f"CREATE WRITER {full} TO {self._name}")
        except Refused as exc:
            if not exc.is_already_exists:
                raise
        exec_res = await self._client.wcl(f"OPEN WRITER SESSION {full}")
        data = exec_res.results[0].data if exec_res.results else {}
        epoch = int((data or {}).get("session_epoch") or 1)
        return AsyncFeedWriter(
            AsyncWriterSessionClient(self._client._transport, full, epoch),
            self._key_codec,
            self._value_codec,
        )

    async def reader(self, name: str, capacity: int = DEFAULT_MAX_PAGE_SIZE) -> AsyncFeedReader:
        await self.ensure()
        full = f"{self._domain}.{_resource(name)}"
        try:
            await self._client.wcl(f"CREATE READER {full} FROM {self._name}")
        except Refused as exc:
            if not exc.is_already_exists:
                raise
        rc = AsyncReaderSessionClient(self._client._transport, full)
        session = await rc.open(capacity=capacity)
        return AsyncFeedReader(
            rc, session, self._key_codec, self._value_codec, default_limit=capacity
        )

    async def temporary_fetch(
        self,
        *,
        after: Optional[Cursor] = None,
        limit: int = DEFAULT_MAX_PAGE_SIZE,
        from_beginning: bool = True,
    ) -> TemporaryFetchPage:
        body: Dict[str, Any] = {
            "feed": self._name,
            "limit": limit,
            "from_beginning": from_beginning,
        }
        if after is not None:
            body["after"] = str(after)
        return _wire.temporary_fetch_page(
            await self._client._transport.post("/v1/readers/temporary/fetch", body)
        )


class AsyncDomain:
    """Async Domain scope."""

    def __init__(self, client: "AsyncWhitewaterClient", name: str):
        self._client = client
        self._name = _dotted(name)

    @property
    def name(self) -> str:
        return self._name

    def feed(
        self,
        name: str,
        value_codec: Optional[Codec] = None,
        key_codec: Optional[Codec] = None,
    ) -> AsyncFeed:
        return AsyncFeed(
            self._client,
            self._name,
            _dotted(name),
            key_codec or utf8_codec(),
            value_codec or utf8_codec(),
        )


class AsyncWhitewaterClient:
    """Native asyncio Whitewater client backed by ``httpx.AsyncClient``."""

    def __init__(
        self,
        api_key: str,
        endpoints: List[str],
        timeout: float = 60.0,
        *,
        tls_ca_pem: Optional[Union[str, bytes]] = None,
        tls_ca_cert_path: Optional[Union[str, os.PathLike]] = None,
    ):
        self._transport = AsyncTransport(
            endpoints, api_key, timeout, tls_ca_pem=tls_ca_pem, tls_ca_cert_path=tls_ca_cert_path
        )

    async def aclose(self) -> None:
        await self._transport.aclose()

    async def __aenter__(self) -> "AsyncWhitewaterClient":
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.aclose()

    async def healthy(self) -> bool:
        health = await self._transport.get("/health")
        return isinstance(health, dict) and health.get("status") == "ok"

    async def wcl(self, script: str, request_id: Optional[uuid.UUID] = None) -> ControlExecution:
        body = {"request_id": str(request_id or uuid.uuid4()), "script": script}
        return _wire.control_execution(await self._transport.post("/v1/admin/wcl", body))

    async def commands(
        self, commands: List[dict], request_id: Optional[uuid.UUID] = None
    ) -> ControlExecution:
        body: Dict[str, Any] = {"commands": commands}
        if request_id is not None:
            body["request_id"] = str(request_id)
        return _wire.control_execution(await self._transport.post("/v1/admin/commands", body))

    def domain(self, name: str) -> AsyncDomain:
        return AsyncDomain(self, name)

    async def create_domain(self, name: str) -> AsyncDomain:
        d = self.domain(name)
        await self.wcl(f"CREATE DOMAIN {d.name}")
        return d

    def writer(self, name: str, session_epoch: int) -> AsyncWriterSessionClient:
        return AsyncWriterSessionClient(self._transport, name, session_epoch)

    def reader(self, name: str) -> AsyncReaderSessionClient:
        return AsyncReaderSessionClient(self._transport, name)

    async def store_lookup(self, store: str, key: bytes) -> StoreValue:
        return _wire.store_value(
            await self._transport.post(
                "/v1/state-stores/lookup",
                {"store": store, "key_base64": _wire.b64(key)},
            )
        )

    async def store_mutate(
        self, store: str, operations: List[dict], mutation_id: Optional[uuid.UUID] = None
    ) -> MutationResult:
        return _wire.mutation_result(
            await self._transport.post(
                "/v1/state-stores/mutate",
                {
                    "mutation_id": str(mutation_id or uuid.uuid4()),
                    "store": store,
                    "operations": operations,
                },
            )
        )
