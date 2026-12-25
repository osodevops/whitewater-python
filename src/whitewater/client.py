"""Whitewater client facades: resource management, Writer session,
Reader session, Subscription member, and Feed operations.

All share one :class:`_transport.Transport`, so endpoint
round-robining and error classification behave identically. Method
shapes mirror the conformance fixture operation vocabulary.
"""

from __future__ import annotations

import json
import os
import re
import struct
import threading
import uuid
from typing import Any, Callable, Dict, List, Optional, Union

from . import _wire
from . import codecs
from .feed import Feed
from ._transport import Transport
from .errors import AmbiguousResult, Conflict, Refused, Unavailable, WhitewaterError
from .models import DEFAULT_MAX_PAGE_SIZE
from .models import (
    MAX_NAMED_KEYS,
    AppendBatchResult,
    AppendResult,
    ControlExecution,
    Cursor,
    FeedAppend,
    Joined,
    MemberPage,
    MutationResult,
    NamedKey,
    ReaderPage,
    ReaderSession,
    ReaderStart,
    Record,
    StorePage,
    StoreRow,
    StoreRows,
    AbstractStoreKeySet,
    StoreKeySet,
    StoreValue,
    TemporaryFetchOptions,
    TemporaryFetchPage,
    WorkLease,
    Extractor,
)

UuidLike = Union[uuid.UUID, str]

_DOTTED_RE = re.compile(r"^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$")


def _dotted(name: str) -> str:
    """Lowercase dotted names (domains, feeds), ≤512 bytes."""
    if not name or len(name) > 512 or not _DOTTED_RE.match(name):
        raise ValueError(f"invalid dotted name: {name!r}")
    return name


def _resource(name: str) -> str:
    """Resource names (writers, readers, subscriptions, roles) share the
    same dotted grammar the server validates for every resource kind."""
    return _dotted(name)


_BLAKE3_IV = (
    0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
    0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19,
)

_BLAKE3_SCHED = (
    (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15),
    (2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8),
    (3, 4, 10, 12, 13, 2, 7, 14, 6, 5, 9, 0, 11, 15, 8, 1),
    (10, 7, 12, 9, 14, 3, 13, 15, 4, 0, 11, 2, 5, 8, 1, 6),
    (12, 13, 9, 11, 15, 10, 14, 8, 7, 2, 5, 3, 0, 1, 6, 4),
    (9, 14, 11, 5, 8, 12, 15, 1, 13, 3, 0, 10, 2, 6, 4, 7),
    (11, 15, 5, 0, 1, 9, 8, 6, 14, 10, 2, 12, 3, 4, 7, 13),
)


def _b3g(v: list, a: int, b: int, c: int, d: int, mx: int, my: int) -> None:
    va = (v[a] + v[b] + mx) & 0xFFFFFFFF
    vd = v[d] ^ va
    vd = ((vd >> 16) | (vd << 16)) & 0xFFFFFFFF
    vc = (v[c] + vd) & 0xFFFFFFFF
    vb = v[b] ^ vc
    vb = ((vb >> 12) | (vb << 20)) & 0xFFFFFFFF
    va = (va + vb + my) & 0xFFFFFFFF
    vd = vd ^ va
    vd = ((vd >> 8) | (vd << 24)) & 0xFFFFFFFF
    vc = (vc + vd) & 0xFFFFFFFF
    vb = vb ^ vc
    vb = ((vb >> 7) | (vb << 25)) & 0xFFFFFFFF
    v[a], v[b], v[c], v[d] = va, vb, vc, vd


def _key_token(key_bytes: bytes) -> bytes:
    padded = key_bytes[:64].ljust(64, bytes(1))
    m = struct.unpack("<16I", padded)
    v = [
        _BLAKE3_IV[0], _BLAKE3_IV[1], _BLAKE3_IV[2], _BLAKE3_IV[3],
        _BLAKE3_IV[4], _BLAKE3_IV[5], _BLAKE3_IV[6], _BLAKE3_IV[7],
        _BLAKE3_IV[0], _BLAKE3_IV[1], _BLAKE3_IV[2], _BLAKE3_IV[3],
        0, 0, min(len(key_bytes), 64), 11,
    ]
    for s in _BLAKE3_SCHED:
        _b3g(v, 0, 4, 8, 12, m[s[0]], m[s[1]])
        _b3g(v, 1, 5, 9, 13, m[s[2]], m[s[3]])
        _b3g(v, 2, 6, 10, 14, m[s[4]], m[s[5]])
        _b3g(v, 3, 7, 11, 15, m[s[6]], m[s[7]])
        _b3g(v, 0, 5, 10, 15, m[s[8]], m[s[9]])
        _b3g(v, 1, 6, 11, 12, m[s[10]], m[s[11]])
        _b3g(v, 2, 7, 8, 13, m[s[12]], m[s[13]])
        _b3g(v, 3, 4, 9, 14, m[s[14]], m[s[15]])
    return struct.pack("<4I", v[0] ^ v[8], v[1] ^ v[9], v[2] ^ v[10], v[3] ^ v[11])


class VirtualClock:
    """Injectable virtual clock ('time machine') for deterministic 24-hour replay."""

    SLOTS_PER_DAY = 96

    def __init__(self, start_ns: int = 0) -> None:
        self._now_ns = int(start_ns)

    def now_ns(self) -> int:
        return self._now_ns

    def set_ns(self, ns: int) -> None:
        self._now_ns = int(ns)

    def advance_ms(self, ms: float) -> None:
        self._now_ns += int(round(ms * 1_000_000))

    def slot_of_day(self) -> int:
        day_ns = 86_400_000_000_000
        slot_ns = 900_000_000_000
        rem = self._now_ns % day_ns
        return min(self.SLOTS_PER_DAY - 1, rem // slot_ns)


class PredictiveAutoTuner:
    """Adaptive and time-of-day predictive client batch tuner."""

    def __init__(
        self, clock: VirtualClock, slider: float, max_batch: int, max_linger_ms: float
    ) -> None:
        self._clock = clock
        self._slider = max(0.0, min(1.0, float(slider)))
        self._max_batch = max(1, int(max_batch))
        self._max_linger_ms = max(0.0, float(max_linger_ms))
        self._recent_rate = 0.0
        self._slot_rates = [0.0] * VirtualClock.SLOTS_PER_DAY
        self._congestion_clamp = 0

    def observe(
        self, records: int, window_ms: float, feedback: Optional[ServerFeedback] = None
    ) -> None:
        secs = max(0.001, window_ms / 1000.0)
        rate = records / secs
        self._recent_rate = self._recent_rate * 0.7 + rate * 0.3
        slot = self._clock.slot_of_day()
        prev = self._slot_rates[slot]
        self._slot_rates[slot] = rate if prev == 0.0 else (prev * 0.6 + rate * 0.4)
        if feedback is not None and (
            feedback.hot_key
            or feedback.pressure > 0.75
            or feedback.queue_depth > 64
            or feedback.commit_latency_us > 100_000
        ):
            self._congestion_clamp = max(1, feedback.recommended_batch_count or 16)
        else:
            self._congestion_clamp = 0

    def evaluate(self, in_flight: int) -> tuple:
        effective = max(self._recent_rate, self._slot_rates[self._clock.slot_of_day()])
        if in_flight == 0 and effective < 50.0:
            return (1, 0.0)
        intensity = max(0.05, min(1.0, effective / 10_000.0))
        cap = int(round(self._max_batch * intensity * (0.25 + 0.75 * self._slider)))
        cap = max(1, min(self._max_batch, cap))
        if self._congestion_clamp > 0:
            cap = min(cap, self._congestion_clamp)
        linger_ms = self._max_linger_ms * intensity * self._slider
        return (cap, linger_ms)


class WriterSessionClient:
    """One named-Writer session: idempotent appends fenced by epoch."""

    def __init__(
        self,
        transport: Transport,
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
        self._routes: List[tuple] = []

    @property
    def route_epoch(self) -> int:
        return self._route_epoch

    def use_compression(self, enabled: bool = True) -> "WriterSessionClient":
        cloned = WriterSessionClient(
            self._transport,
            self._writer,
            self._session_epoch,
            compression=enabled,
            binary_appends=self._binary_appends,
        )
        cloned._route_epoch = self._route_epoch
        cloned._routes = list(self._routes)
        return cloned

    def use_binary(self, enabled: bool = True) -> "WriterSessionClient":
        cloned = WriterSessionClient(
            self._transport,
            self._writer,
            self._session_epoch,
            compression=self._compression,
            binary_appends=enabled,
        )
        cloned._route_epoch = self._route_epoch
        cloned._routes = list(self._routes)
        return cloned

    def use_json(self, enabled: bool = True) -> "WriterSessionClient":
        return self.use_binary(not enabled)

    def validate_write(self, key: Optional[bytes], payload: Optional[bytes]) -> None:
        feed = self._transport.schema_registry.feed_for_writer(self._writer)
        if feed:
            self._transport.schema_registry.validate_resource_write(feed, key, payload)

    def append(
        self,
        key: Optional[bytes],
        payload: bytes,
        *,
        request_id: Optional[uuid.UUID] = None,
        event_time_ns: Optional[int] = None,
        metadata: Optional[Dict[str, bytes]] = None,
    ) -> AppendResult:
        self.validate_write(key, payload)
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
        return _wire.append_result(self._transport.post("/v1/writers/append", body))

    def apply_route_node(self, node: Any) -> None:
        if not isinstance(node, dict):
            return
        epoch = node.get("route_epoch", 0)
        raw = node.get("range_routes") or node.get("routes")
        if not isinstance(raw, list) or not raw:
            return
        entries = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            end_hex = item.get("end_exclusive")
            end_bytes = (
                bytes.fromhex(end_hex)
                if isinstance(end_hex, str) and len(end_hex) == 32
                else None
            )
            # An owner no configured endpoint reports stays "": the batch
            # goes to any Node, which forwards. Names are never guessed.
            owner_base = self._transport.endpoint_for_node(item.get("owner") or "")
            entries.append((end_bytes, owner_base))
        self._route_epoch = int(epoch) if isinstance(epoch, int) else 0
        self._routes = entries

    def refresh_routes(self) -> int:
        response = self._transport.post("/v1/writers/routes", {"writer": self._writer})
        self.apply_route_node(response)
        return self._route_epoch

    def _select_route_index(self, key: Optional[bytes]) -> int:
        routes = self._routes
        if len(routes) <= 1 or not key:
            return 0
        tok = _key_token(key)
        for idx, (end_bytes, _) in enumerate(routes):
            if end_bytes is None or tok < end_bytes:
                return idx
        return len(routes) - 1

    def append_batch(self, records: List[dict]) -> AppendBatchResult:
        """Append many records; each entry takes request_id/key/payload/
        event_time_ns/metadata as in :meth:`append`."""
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
                    sub = self._send_sub_batch(routes[r_idx][1], sub_records, cached_epoch)
                    last_fb = sub.feedback
                    for j, orig_idx in enumerate(idx_buckets[r_idx]):
                        ordered[orig_idx] = sub.results[j]
                return AppendBatchResult(results=ordered, feedback=last_fb)  # type: ignore[arg-type]
        target = (
            routes[self._select_route_index(records[0].get("key"))][1]
            if routes and records
            else ""
        )
        return self._send_sub_batch(target, records, cached_epoch)

    def _send_sub_batch(
        self, target: str, records: List[dict], cached_epoch: int
    ) -> AppendBatchResult:
        prepared = []
        for r in records:
            self.validate_write(r.get("key"), r.get("payload"))
            prepared.append(
                {
                    "request_id": r.get("request_id") or uuid.uuid4(),
                    "key": r.get("key"),
                    "payload": r["payload"],
                    "event_time_ns": r.get("event_time_ns"),
                    "metadata": r.get("metadata") or {},
                }
            )
        if self._binary_appends and isinstance(self._transport, Transport):
            page = _wire.encode_append_frame_page(
                self._writer, self._session_epoch, self._compression, prepared
            )
            if page is not None:
                if target:
                    try:
                        raw, _ct, route_epoch = self._transport.post_frames_on(
                            target, "/v1/writers/append-batch", page
                        )
                    except Unavailable:
                        raw, _ct, route_epoch = self._transport.post_frames_on(
                            "", "/v1/writers/append-batch", page
                        )
                else:
                    raw, _ct, route_epoch = self._transport.post_frames_on(
                        "", "/v1/writers/append-batch", page
                    )
                if len(raw) >= 4 and raw[:4] == b"FSB1":
                    results, fb = _wire.decode_batch_response_frames(raw, route_epoch)
                else:
                    response = json.loads(raw) if raw else {}
                    fb = _wire.feedback(response.get("feedback"))
                    if fb.route_epoch == 0 and route_epoch > 0:
                        fb = _wire.ServerFeedback(
                            recommended_batch_count=fb.recommended_batch_count,
                            recommended_batch_bytes=fb.recommended_batch_bytes,
                            pressure=fb.pressure,
                            retry_after_ms=fb.retry_after_ms,
                            max_frame_bytes=fb.max_frame_bytes,
                            hot_key=fb.hot_key,
                            route_epoch=route_epoch,
                            queue_depth=fb.queue_depth,
                            commit_latency_us=fb.commit_latency_us,
                        )
                    results = [_wire.append_result(item) for item in response.get("results") or []]
                if fb.route_epoch > 0 and cached_epoch > 0 and fb.route_epoch != cached_epoch:
                    try:
                        self.refresh_routes()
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
        if target and hasattr(self._transport, "post_on"):
            try:
                response = self._transport.post_on(target, "/v1/writers/append-batch", body)
            except Unavailable:
                response = self._transport.post("/v1/writers/append-batch", body)
        else:
            response = self._transport.post("/v1/writers/append-batch", body)
        fb = _wire.feedback(response.get("feedback"))
        if fb.route_epoch > 0 and cached_epoch > 0 and fb.route_epoch != cached_epoch:
            try:
                self.refresh_routes()
            except Exception:
                pass
        return AppendBatchResult(
            results=[_wire.append_result(item) for item in response.get("results") or []],
            feedback=fb,
        )


class ReaderSessionClient:
    """One named-Reader session: open/fetch/ack/close with durable resume."""

    def __init__(self, transport: Transport, reader: str):
        self._transport = transport
        self._reader = reader

    def open(self, capacity: int = DEFAULT_MAX_PAGE_SIZE, request_id: Optional[uuid.UUID] = None) -> ReaderSession:
        body = {
            "request_id": str(request_id or uuid.uuid4()),
            "reader": self._reader,
            "capacity": capacity,
        }
        return _wire.reader_session(self._transport.post("/v1/readers/open", body))

    def fetch(
        self,
        session: ReaderSession,
        limit: Optional[int] = None,
        request_id: Optional[uuid.UUID] = None,
    ) -> ReaderPage:
        body = {
            "request_id": str(request_id or uuid.uuid4()),
            "reader": self._reader,
            "session_epoch": session.session_epoch,
        }
        if limit is not None:
            body["limit"] = limit
        return _wire.reader_page(self._transport.post("/v1/readers/fetch", body))

    def ack(
        self,
        session: ReaderSession,
        cursor,
        request_id: Optional[uuid.UUID] = None,
    ) -> ReaderSession:
        body = {
            "request_id": str(request_id or uuid.uuid4()),
            "reader": self._reader,
            "session_epoch": session.session_epoch,
            "cursor": str(cursor),
        }
        return _wire.reader_session(self._transport.post("/v1/readers/ack", body))

    def close(self, session: ReaderSession) -> ReaderSession:
        body = {
            "request_id": str(uuid.uuid4()),
            "reader": self._reader,
            "session_epoch": session.session_epoch,
        }
        return _wire.reader_session(self._transport.post("/v1/readers/close", body))


class SubscriptionMemberClient:
    """One cooperating member of a named Subscription.

    Delivery is at-least-once and fenced at commit: fetch under a held
    lease, then ack the page's ``cursor``/``positions`` verbatim.
    """

    def __init__(self, transport: Transport, subscription: str):
        self._transport = transport
        self._subscription = subscription

    def _lease_body(
        self,
        member: Joined,
        work_id: UuidLike,
        lease_epoch: Optional[int],
    ) -> dict:
        body = {
            "subscription": self._subscription,
            "request_id": str(uuid.uuid4()),
            "member_id": str(member.member_id),
            "member_epoch": member.member_epoch,
            "work_id": str(work_id),
        }
        if lease_epoch is not None:
            body["lease_epoch"] = lease_epoch
        return body

    def join(self, member_id: UuidLike) -> Joined:
        body = {
            "subscription": self._subscription,
            "request_id": str(uuid.uuid4()),
            "member_id": str(member_id),
        }
        response = self._transport.post("/v1/subscriptions/members/join", body)
        return Joined(
            member_id=uuid.UUID(str(member_id)),
            member_epoch=response["member_epoch"],
            ownership_epoch=response.get("ownership_epoch", 0),
            tick=response.get("tick", 0),
        )

    def claim(
        self,
        member: Joined,
        work_id: UuidLike,
        lease_ticks: Optional[int] = None,
    ) -> WorkLease:
        return self._lease("/v1/subscriptions/members/claim", member, work_id, None, lease_ticks)

    def renew(
        self,
        member: Joined,
        lease: WorkLease,
        lease_ticks: Optional[int] = None,
    ) -> WorkLease:
        return self._lease(
            "/v1/subscriptions/members/renew",
            member,
            lease.work_id,
            lease.lease_epoch,
            lease_ticks,
        )

    def _lease(
        self,
        path: str,
        member: Joined,
        work_id: UuidLike,
        lease_epoch: Optional[int],
        lease_ticks: Optional[int],
    ) -> WorkLease:
        body = self._lease_body(member, work_id, lease_epoch)
        if lease_ticks is not None:
            body["lease_ticks"] = lease_ticks
        response = self._transport.post(path, body)
        lease = response.get("lease")
        if not lease:
            raise Conflict(409, "lease.refused", "work claim was not granted")
        return WorkLease(
            work_id=uuid.UUID(lease["work_id"]),
            member_id=uuid.UUID(lease["member_id"]),
            member_epoch=lease["member_epoch"],
            lease_epoch=lease["lease_epoch"],
            expires_at_tick=lease.get("expires_at_tick", 0),
        )

    def release(self, member: Joined, lease: WorkLease) -> None:
        self._transport.post(
            "/v1/subscriptions/members/release",
            self._lease_body(member, lease.work_id, lease.lease_epoch),
        )

    def fetch(
        self,
        member: Joined,
        lease: WorkLease,
        limit: Optional[int] = None,
    ) -> MemberPage:
        body = self._lease_body(member, lease.work_id, lease.lease_epoch)
        if limit is not None:
            body["limit"] = limit
        return _wire.member_page(self._transport.post("/v1/subscriptions/members/fetch", body))

    def ack(self, member: Joined, lease: WorkLease, page: MemberPage) -> None:
        body = self._lease_body(member, lease.work_id, lease.lease_epoch)
        if page.cursor is not None:
            body["cursor"] = str(page.cursor)
        body["positions"] = dict(page.positions)
        self._transport.post("/v1/subscriptions/members/ack", body)


class FeedClient:
    """Ad-hoc Feed operations: committed record reads, anonymous
    temporary fetches, and single-shot appends with a caller-supplied
    writer identity — no named session required."""

    def __init__(self, transport: Transport, *, compression: bool = False):
        self._transport = transport
        self._compression = compression

    def use_compression(self, enabled: bool = True) -> "FeedClient":
        return FeedClient(self._transport, compression=enabled)

    def records(
        self,
        feed: str,
        limit: Optional[int] = None,
        after: Optional[Cursor] = None,
    ) -> List[Record]:
        """Committed record history via ``GET /v1/feeds/records``."""
        path = "/v1/feeds/records?feed=" + feed
        if limit is not None:
            path += "&limit=" + str(limit)
        if after is not None:
            path += "&after=" + str(after)
        return _wire.records(self._transport.get(path))

    def temporary_fetch(
        self,
        feed: str,
        options: Optional[TemporaryFetchOptions] = None,
    ) -> TemporaryFetchPage:
        """Anonymous temporary Reader fetch: bounded page after a Cursor,
        ``new_only`` positioning, or ``tail`` + ``wait_ms`` long-poll."""
        options = options or TemporaryFetchOptions()
        body: Dict[str, Any] = {"feed": feed}
        if options.after is not None:
            body["after"] = str(options.after)
        if options.limit is not None:
            body["limit"] = options.limit
        if options.new_only:
            body["new_only"] = True
        if options.tail:
            body["tail"] = True
        if options.wait_ms is not None:
            body["wait_ms"] = options.wait_ms
        if options.after_event_time_ns is not None:
            body["after_event_time_ns"] = str(options.after_event_time_ns)
        return _wire.temporary_fetch_page(
            self._transport.post("/v1/readers/temporary/fetch", body)
        )

    def append(self, feed: str, record: FeedAppend) -> AppendResult:
        """Ad-hoc append; identical ``request_id`` retries dedupe."""
        self._transport.schema_registry.validate_resource_write(feed, record.key, record.payload)
        body = _wire.feed_append_request(feed, record)
        if self._compression:
            body["use_compression"] = True
        return _wire.append_result(self._transport.post("/v1/feeds/append", body))

    _LOAD_PAGE = 512

    def load(
        self,
        feed: str,
        start: ReaderStart,
        sink: Callable[[List[Record]], None],
    ) -> int:
        """Bulk-read committed Feed history once, from ``start``, delivering
        each page to ``sink`` until the current frontier is drained. Returns
        the number of records delivered. Use
        :meth:`WhitewaterClient.subscribe` when the sink should keep
        receiving.

        ``ReaderStart.now()`` loads nothing (the frontier is empty at call
        time); ``cursor``/``timestamp_ns`` resume from that point.
        """
        options = _load_first_page(start)
        loaded = 0
        while True:
            page = self.temporary_fetch(feed, options)
            if not page.records:
                return loaded
            sink(page.records)
            loaded += len(page.records)
            options = TemporaryFetchOptions(
                after=page.next_cursor, limit=self._LOAD_PAGE
            )


def _load_first_page(start: ReaderStart) -> TemporaryFetchOptions:
    if start.kind == "now":
        return TemporaryFetchOptions(new_only=True)
    if start.kind == "cursor":
        return TemporaryFetchOptions(after=start.cursor_value, limit=FeedClient._LOAD_PAGE)
    if start.kind == "timestamp":
        return TemporaryFetchOptions(
            after_event_time_ns=start.nanos, limit=FeedClient._LOAD_PAGE
        )
    return TemporaryFetchOptions(limit=FeedClient._LOAD_PAGE)


class Subscription:
    """A running feed subscription: a named Reader session polled on a
    background thread, invoking ``on_records`` per fetched page and
    acknowledging durable progress after each delivered batch.

    The thread is non-daemon, so a live Subscription keeps the process
    running — call :meth:`close` (or use a ``with`` block) to exit.

    Error policy: transient refusals (:class:`Unavailable`,
    :class:`AmbiguousResult`) retry after a short pause.
    :class:`StaleSession` — another client opened the same Reader —
    terminates the subscription rather than fencing back. Any other
    failure also terminates. Terminal errors reach ``on_error`` and
    :attr:`failure`.
    """

    _EMPTY_POLL_S = 0.25
    _RETRY_S = 1.0

    def __init__(
        self,
        client: "WhitewaterClient",
        reader_name: str,
        feed: str,
        start: ReaderStart,
        capacity: int,
        on_records: Callable[[List[Record]], None],
        on_error: Optional[Callable[[WhitewaterError], None]],
    ):
        self._stop = threading.Event()
        self._failure: Optional[WhitewaterError] = None
        self._thread = threading.Thread(
            target=self._run,
            args=(client, reader_name, feed, start, capacity, on_records, on_error),
            name=f"whitewater-subscription-{reader_name}",
            daemon=False,
        )
        self._thread.start()

    @property
    def running(self) -> bool:
        """False once the loop has exited (closed or failed)."""
        return not self._stop.is_set() and self._thread.is_alive()

    @property
    def failure(self) -> Optional[WhitewaterError]:
        """The terminal error, when the loop stopped on a failure."""
        return self._failure

    def close(self) -> None:
        """Signal stop, release the Reader session, and join the thread."""
        self._stop.set()
        self._thread.join(timeout=10)

    def __enter__(self) -> "Subscription":
        return self

    def __exit__(self, *_exc) -> None:
        self.close()

    def _run(
        self,
        client: "WhitewaterClient",
        reader_name: str,
        feed: str,
        start: ReaderStart,
        capacity: int,
        on_records: Callable[[List[Record]], None],
        on_error: Optional[Callable[[WhitewaterError], None]],
    ) -> None:
        try:
            self._ensure_reader(client, reader_name, feed, start)
            reader = client._reader(reader_name)
            session = self._open_with_retry(reader, capacity)
            if session is None:
                return          # stopped while waiting to open
            try:
                while not self._stop.is_set():
                    try:
                        page = reader.fetch(session, capacity)
                        if page.records:
                            on_records(page.records)
                            if page.delivered_cursor is not None:
                                session = reader.ack(session, page.delivered_cursor)
                        else:
                            self._stop.wait(self._EMPTY_POLL_S)
                    except WhitewaterError as error:
                        if not _retryable(error):
                            raise
                        self._stop.wait(self._RETRY_S)
            finally:
                try:
                    reader.close(session)
                except WhitewaterError:
                    pass    # Session may already be superseded.
        except WhitewaterError as error:
            if not self._stop.is_set():
                self._failure = error
                if on_error is not None:
                    on_error(error)
        finally:
            self._stop.set()

    @staticmethod
    def _ensure_reader(
        client: "WhitewaterClient", reader_name: str, feed: str, start: ReaderStart
    ) -> None:
        """Declare the Reader when missing; an existing Reader is reused."""
        try:
            client._create_reader(reader_name, feed, start)
        except WhitewaterError as error:
            if not error.is_already_exists:
                raise

    def _open_with_retry(self, reader, capacity: int) -> Optional[ReaderSession]:
        while not self._stop.is_set():
            try:
                return reader.open(capacity)
            except WhitewaterError as error:
                if not _retryable(error):
                    raise
                self._stop.wait(self._RETRY_S)
        return None


def _retryable(error: WhitewaterError) -> bool:
    return isinstance(error, (Unavailable, AmbiguousResult))


class WhitewaterClient:
    """Entry point: resource management (WCL, typed commands, health) plus
    the Writer, Reader, Subscription-member, and Feed facades."""

    def __init__(
        self,
        api_key: str,
        endpoints: List[str],
        timeout: float = 60.0,
        *,
        tls_ca_pem: Optional[Union[str, bytes]] = None,
        tls_ca_cert_path: Optional[Union[str, os.PathLike]] = None,
    ):
        self._transport = Transport(
            endpoints,
            api_key,
            timeout,
            tls_ca_pem=tls_ca_pem,
            tls_ca_cert_path=tls_ca_cert_path,
        )
        self._feeds = FeedClient(self._transport)
        self._state_stores = StateStoresClient(self._transport)

    def wcl(self, script: str, request_id: Optional[uuid.UUID] = None) -> ControlExecution:
        """Execute a WCL script; identical ``request_id`` retries return the
        original committed execution."""
        body = {
            "request_id": str(request_id or uuid.uuid4()),
            "script": script,
        }
        return _wire.control_execution(self._transport.post("/v1/admin/wcl", body))

    def commands(
        self,
        commands: List[dict],
        request_id: Optional[uuid.UUID] = None,
    ) -> ControlExecution:
        """Execute typed control commands, e.g.
        ``[{"command": "show", "kind": "feeds"}]``."""
        body: Dict[str, Any] = {"commands": commands}
        if request_id is not None:
            body["request_id"] = str(request_id)
        return _wire.control_execution(self._transport.post("/v1/admin/commands", body))

    def healthy(self) -> bool:
        """Liveness of the contacted Node."""
        health = self._transport.get("/health")
        return isinstance(health, dict) and health.get("status") == "ok"

    # ---- Resource management --------------------------------------------------
    # Typed convenience over :meth:`wcl`: each method builds one WCL statement
    # and executes it. Names are validated before interpolation, so a bad value
    # fails locally rather than reaching the Control Plane.

    def create_domain(self, name: str) -> "Domain":
        """``CREATE DOMAIN <name>`` — returns the :class:`Domain` handle:
        the only way to work Feeds, Writers, Readers, Subscriptions,
        Pipes, and Stores from this client.

            shop = client.create_domain("shop")
            shop.create_feed("orders")      # CREATE FEED shop.orders
        """
        self.wcl("CREATE DOMAIN " + _dotted(name))
        return self.domain(name)

    def _create_feed(self, name: str) -> ControlExecution:
        """``CREATE FEED <dotted.name>``"""
        return self.wcl("CREATE FEED " + _dotted(name))

    def set_domain_schema(self, domain: str, schema) -> ControlExecution:
        """``SET SCHEMA ON DOMAIN <name>`` — the Domain's inherited default."""
        return self._set_schema("domain", domain, schema)

    def _set_feed_schema(self, feed: str, schema) -> ControlExecution:
        """``SET SCHEMA ON FEED <feed>`` — overrides the named sides."""
        return self._set_schema("feed", feed, schema)

    def clear_domain_schema(self, domain: str) -> ControlExecution:
        """``DROP SCHEMA ON DOMAIN <name>``"""
        return self._clear_schema("domain", domain)

    def _clear_feed_schema(self, feed: str) -> ControlExecution:
        """``DROP SCHEMA ON FEED <feed>`` — reverts to Domain inheritance."""
        return self._clear_schema("feed", feed)

    def _set_schema(self, kind: str, name: str, schema) -> ControlExecution:
        if schema is None:
            raise Refused(400, "schema.required", "schema is required")
        return self.commands([{
            "command": "set_schema",
            "scope": {"kind": kind, "name": _dotted(name)},
            "schema": schema.wire(),
        }])

    def _clear_schema(self, kind: str, name: str) -> ControlExecution:
        return self.commands([{
            "command": "clear_schema",
            "scope": {"kind": kind, "name": _dotted(name)},
        }])

    def _create_writer(self, name: str, feed: str) -> ControlExecution:
        """``CREATE WRITER <name> TO <feed>``"""
        r_name = _resource(name)
        f_name = _dotted(feed)
        self._transport.schema_registry.register_writer_feed(r_name, f_name)
        return self.wcl(
            f"CREATE WRITER {r_name} TO {f_name}"
        )

    def _create_reader(
        self, name: str, feed: str, start: Optional["ReaderStart"] = None
    ) -> ControlExecution:
        """``CREATE READER <name> FROM <feed> [START AT <start>]`` —
        BEGINNING when ``start`` is omitted."""
        return self._create_from(
            "READER", name, feed, start or ReaderStart.beginning()
        )

    # ---- strongly-typed Domains ---------------------------------------------
    # A Domain owns every Feed it prefixes (shop owns shop.orders). The
    # typed entry point:
    #
    #   shop = client.domain("shop")
    #   reader = (shop.create_reader("orders")
    #       .reader_id("fulfillment")
    #       .reader_start_point(ReaderStart.BEGINNING)
    #       .open())

    def domain(self, name: str) -> "Domain":
        """A lazy :class:`Domain` handle — no I/O until a catalog
        accessor runs; :meth:`Domain.feed` name composition stays free."""
        from .domain import Domain

        return Domain(self, name)

    def get_domain(self, name: str) -> "Domain":
        """:meth:`domain` plus an immediate snapshot load — verifies the
        Domain exists now."""
        return self.domain(name).refresh()

    def _create_subscription(
        self, name: str, feed: str, start: Optional["ReaderStart"] = None
    ) -> ControlExecution:
        """``CREATE SUBSCRIPTION <name> FROM <feed> [START AT <start>]``"""
        return self._create_from(
            "SUBSCRIPTION", name, feed, start or ReaderStart.beginning()
        )

    def _create_from(
        self, kind: str, name: str, feed: str, start: "ReaderStart"
    ) -> ControlExecution:
        return self.wcl(
            f"CREATE {kind} {_resource(name)} FROM {_dotted(feed)} START AT {start.wcl}"
        )

    def create_role(self, name: str) -> ControlExecution:
        """``CREATE ROLE <name>``"""
        return self.wcl("CREATE ROLE " + _resource(name))

    def _open_writer_session(self, writer: str) -> ControlExecution:
        """``OPEN WRITER SESSION <name>``; the returned epoch feeds
        :meth:`writer`."""
        return self.wcl("OPEN WRITER SESSION " + _resource(writer))

    def _seek_reader(self, reader: str, start: "ReaderStart") -> ControlExecution:
        """``SEEK READER <name> TO <start>`` — repositions a durable Reader."""
        return self.wcl(f"SEEK READER {_resource(reader)} TO {start.wcl}")

    def describe_domain(self, name: str) -> ControlExecution:
        """``DESCRIBE DOMAIN <name>``"""
        return self._describe("DOMAIN", name, True)

    def _describe_feed(self, name: str) -> ControlExecution:
        """``DESCRIBE FEED <dotted.name>``"""
        return self._describe("FEED", name, True)

    def _describe_writer(self, name: str) -> ControlExecution:
        """``DESCRIBE WRITER <name>``"""
        return self._describe("WRITER", name, False)

    def _describe_reader(self, name: str) -> ControlExecution:
        """``DESCRIBE READER <name>``"""
        return self._describe("READER", name, False)

    def _describe_subscription(self, name: str) -> ControlExecution:
        """``DESCRIBE SUBSCRIPTION <name>``"""
        return self._describe("SUBSCRIPTION", name, False)

    def describe_role(self, name: str) -> ControlExecution:
        """``DESCRIBE ROLE <name>``"""
        return self._describe("ROLE", name, False)

    def rename_domain(self, current: str, renamed: str) -> ControlExecution:
        """``RENAME DOMAIN <current> TO <renamed>``"""
        return self._rename("DOMAIN", current, renamed, True)

    def _rename_feed(self, current: str, renamed: str) -> ControlExecution:
        """``RENAME FEED <current> TO <renamed>``"""
        return self._rename("FEED", current, renamed, True)

    def _rename_writer(self, current: str, renamed: str) -> ControlExecution:
        """``RENAME WRITER <current> TO <renamed>``"""
        return self._rename("WRITER", current, renamed, False)

    def _rename_reader(self, current: str, renamed: str) -> ControlExecution:
        """``RENAME READER <current> TO <renamed>``"""
        return self._rename("READER", current, renamed, False)

    def _rename_subscription(self, current: str, renamed: str) -> ControlExecution:
        """``RENAME SUBSCRIPTION <current> TO <renamed>``"""
        return self._rename("SUBSCRIPTION", current, renamed, False)

    def rename_role(self, current: str, renamed: str) -> ControlExecution:
        """``RENAME ROLE <current> TO <renamed>``"""
        return self._rename("ROLE", current, renamed, False)

    def drop_domain(self, name: str) -> ControlExecution:
        """``DROP DOMAIN <name>``"""
        return self._drop("DOMAIN", name, True)

    def _drop_feed(self, name: str) -> ControlExecution:
        """``DROP FEED <dotted.name>``"""
        return self._drop("FEED", name, True)

    def _drop_writer(self, name: str) -> ControlExecution:
        """``DROP WRITER <name>``"""
        return self._drop("WRITER", name, False)

    def _drop_reader(self, name: str) -> ControlExecution:
        """``DROP READER <name>``"""
        return self._drop("READER", name, False)

    def _drop_subscription(self, name: str) -> ControlExecution:
        """``DROP SUBSCRIPTION <name>``"""
        return self._drop("SUBSCRIPTION", name, False)

    def drop_role(self, name: str) -> ControlExecution:
        """``DROP ROLE <name>``"""
        return self._drop("ROLE", name, False)

    def list_domains(self) -> ControlExecution:
        """``SHOW DOMAINS`` — rows live in ``results[0].data``."""
        return self.wcl("SHOW DOMAINS")

    def _list_feeds(self) -> ControlExecution:
        """``SHOW FEEDS``"""
        return self.wcl("SHOW FEEDS")

    def _list_writers(self) -> ControlExecution:
        """``SHOW WRITERS``"""
        return self.wcl("SHOW WRITERS")

    def _list_readers(self) -> ControlExecution:
        """``SHOW READERS``"""
        return self.wcl("SHOW READERS")

    def _list_subscriptions(self) -> ControlExecution:
        """``SHOW SUBSCRIPTIONS``"""
        return self.wcl("SHOW SUBSCRIPTIONS")

    def list_roles(self) -> ControlExecution:
        """``SHOW ROLES``"""
        return self.wcl("SHOW ROLES")

    def list_grants(self) -> ControlExecution:
        """``SHOW GRANTS``"""
        return self.wcl("SHOW GRANTS")

    def _describe(self, kind: str, name: str, dotted: bool) -> ControlExecution:
        return self.wcl(f"DESCRIBE {kind} {self._name(name, dotted)}")

    def _rename(
        self, kind: str, current: str, renamed: str, dotted: bool
    ) -> ControlExecution:
        return self.wcl(
            f"RENAME {kind} {self._name(current, dotted)} TO {self._name(renamed, dotted)}"
        )

    def _drop(self, kind: str, name: str, dotted: bool) -> ControlExecution:
        return self.wcl(f"DROP {kind} {self._name(name, dotted)}")

    @staticmethod
    def _name(name: str, dotted: bool) -> str:
        return _dotted(name) if dotted else _resource(name)

    def _writer(self, name: str, session_epoch: int) -> WriterSessionClient:
        return WriterSessionClient(self._transport, name, session_epoch)

    def _reader(self, name: str) -> ReaderSessionClient:
        return ReaderSessionClient(self._transport, name)

    def _subscription_member(self, subscription: str) -> SubscriptionMemberClient:
        return SubscriptionMemberClient(self._transport, subscription)

    _SUBSCRIBE_CAPACITY = DEFAULT_MAX_PAGE_SIZE

    def _subscribe(
        self,
        reader: str,
        feed: str,
        start: ReaderStart,
        on_records: Callable[[List[Record]], None],
        on_error: Optional[Callable[[WhitewaterError], None]] = None,
        max_page_size: Optional[int] = None,
    ) -> "Subscription":
        """Subscribe durably to a Feed: ensures a Reader named ``reader``
        exists (creating it at ``start`` when missing), opens a session,
        and invokes ``on_records`` per fetched page on a background thread,
        acknowledging after each batch.

        The returned :class:`Subscription` keeps the process running until
        ``close()`` (or a ``with`` block exits); terminal errors reach
        ``on_error`` and ``subscription.failure``::

            with client.domain("hr").subscribe("hr-view", "employees",
                                  ReaderStart.beginning(), handle_records) as sub:
                time.sleep(...)             # or just keep working
        """
        return Subscription(
            self,
            reader,
            feed,
            start,
            max_page_size or self._SUBSCRIBE_CAPACITY,
            on_records,
            on_error,
        )

    def _state_store(
        self,
        name: str,
        key_codec=None,
        value_codec=None,
        *,
        key_type=None,
        value_type=None,
    ) -> "StateStore":
        """A typed facade over the node-side StateStore ``name`` — rows
        live on the Nodes (RF3 + Fjall); this client holds no state.

        The default binding takes ``str`` keys and ``str`` payloads
        (UTF-8) — plain JSON flows with no codec ceremony; raw binary
        opts in via ``value_type=bytes``/``value_codec=codecs.raw()``.
        Pass ``value_type``/``value_codec`` (and optionally ``key_type``/
        ``key_codec``) for other shapes::

            store = client.domain("app").state_store("users", value_type=User)
            store.put("u1", User("matt", "eng"))
            user = store.get("u1").payload            # decoded — never .encode()
        """
        key_codec = key_codec or (
            codecs.for_simple_key_type(key_type) if key_type is not None else codecs.utf8()
        )
        value_codec = value_codec or (
            codecs.for_type(value_type) if value_type is not None else codecs.utf8()
        )
        return StateStore(self._transport, name, key_codec, value_codec)

    def _feed(
        self,
        name: str,
        key_codec=None,
        value_codec=None,
        *,
        key_type=None,
        value_type=None,
    ) -> "Feed":
        """A typed facade over Feed ``name`` — the immutable temporal
        history on the Nodes. The bound codecs serialize on write and
        deserialize on read::

            orders = client.domain("orders").feed("events", value_type=Order)
            orders.writer("ingest").append("order-1", order)   # encoded
            with orders.reader("audit", max_page_size=64) as reader:
                order = reader.fetch().records[0].value        # decoded

        Default binding: ``str`` keys + ``str`` payloads (UTF-8) —
        un-schema-backed JSON flows with zero codec ceremony; raw
        binary opts in via ``value_type=bytes``/``value_codec=codecs.raw()``.
        Codecs are shared with :meth:`state_store` — ``codecs.utf8()``,
        ``codecs.raw()``, ``codecs.json_of(T)``, ``codecs.of(enc, dec)``.
        """
        key_codec = key_codec or (
            codecs.for_type(key_type) if key_type is not None else codecs.utf8()
        )
        value_codec = value_codec or (
            codecs.for_type(value_type) if value_type is not None else codecs.utf8()
        )
        return Feed(self, _dotted(name), key_codec, value_codec)

    def close(self) -> None:
        self._transport.close()

    def __enter__(self) -> "WhitewaterClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()




    # ---- Pipe declaration ----------------------------------------------
    # Typed ``define_pipe`` builders over :meth:`commands`. Names validate
    # locally, so a bad value fails before reaching the Control Plane.

    def _define_forward_pipe(
        self, name: str, subscription: str, output_feed: str
    ) -> ControlExecution:
        """``DEFINE PIPE`` — the copy Pipe: every record ``subscription``
        delivers is appended to ``output_feed`` unchanged."""
        from .operations import PipeOperation
        return self.commands([
            {
                "command": "define_pipe",
                "name": _dotted(name),
                "subscription": _resource(subscription),
                "output_feed": _dotted(output_feed),
                "operation": PipeOperation.forward().to_wire(),
            }
        ])

    def _define_enrich_pipe(
        self,
        name: str,
        subscription: str,
        output_feed: str,
        store: str,
        operation: "PipeOperation",
        quarantine_feed: Optional[str] = None,
    ) -> ControlExecution:
        """``DEFINE PIPE ... ENRICH FROM <store>`` — point-lookup
        enrichment resolving against ``store`` into ``output_feed``.
        ``quarantine_feed`` names the miss-quarantine target when the
        operation's miss disposition is ``EnrichMiss.QUARANTINE``."""
        from .operations import PipeOperation
        if not isinstance(operation, PipeOperation):
            raise TypeError("enrich pipes take PipeOperation.enrich(...)")
        if operation.operation != "enrich":
            raise ValueError("enrich pipes take PipeOperation.enrich(...)")
        command: Dict[str, Any] = {
            "command": "define_pipe",
            "name": _dotted(name),
            "subscription": _resource(subscription),
            "output_feed": _dotted(output_feed),
            "output_store": _dotted(store),
        }
        if quarantine_feed is not None:
            command["quarantine_feed"] = _dotted(quarantine_feed)
        command["operation"] = operation.to_wire()
        return self.commands([command])

    def _define_window_pipe(
        self,
        name: str,
        subscription: str,
        output_store: str,
        operation: "PipeOperation",
        emit_feed: Optional[str] = None,
    ) -> ControlExecution:
        """``DEFINE PIPE ... TO STATESTORE <store>`` — rolling-window
        aggregation accumulating into ``output_store``. ``emit_feed``
        optionally emits closed panes and requires the operation declare
        ``max_late_ns``."""
        from .operations import PipeOperation
        if not isinstance(operation, PipeOperation):
            raise TypeError("window pipes take PipeOperation.window(...)")
        if operation.operation != "window":
            raise ValueError("window pipes take PipeOperation.window(...)")
        command: Dict[str, Any] = {
            "command": "define_pipe",
            "name": _dotted(name),
            "subscription": _resource(subscription),
            "output_store": _dotted(output_store),
        }
        if emit_feed is not None:
            command["emit_feed"] = _dotted(emit_feed)
        command["operation"] = operation.to_wire()
        return self.commands([command])

    # ---- Pipe lifecycle ------------------------------------------------

    def _pipe(self, name: str) -> "Pipe":
        """Bind a declared Pipe for lifecycle operations:
        ``describe``/``pause``/``resume``/``drop``."""
        from .operations import Pipe
        return Pipe(self, name)

    def _pipes(self) -> List["PipeInfo"]:
        """``SHOW PIPES``: the catalog of declared Pipes."""
        from .operations import decode_pipes
        execution = self.commands([{"command": "show", "kind": "pipes"}])
        data = execution.results[0].data if execution.results else {}
        rows = data.get("rows", data) if isinstance(data, dict) else data
        return decode_pipes(rows)

    # ---- Index queries --------------------------------------------------

    def _query_index(
        self,
        index: str,
        predicate: "IndexPredicate",
        limit: Optional[int] = None,
        strict: bool = False,
        wait_ms: Optional[int] = None,
    ) -> "IndexPage":
        """Query a replicated Index by ``IndexPredicate`` — exact, prefix,
        or range over typed values. ``strict`` waits for the committed
        target rather than answering stale; ``wait_ms`` bounds that wait."""
        body: Dict[str, Any] = {"index": _dotted(index)}
        body.update(predicate.wire_fields())
        body["strict"] = strict
        if limit is not None:
            body["limit"] = limit
        if wait_ms is not None:
            body["wait_ms"] = wait_ms
        from .operations import decode_index_page
        return decode_index_page(
            self._transport.post("/v1/indexes/query", body))

    # ---- Demand observability -------------------------------------------

    def demand_feeds(self) -> "DemandReport":
        """``GET /v1/admin/demand/feeds`` — per-Feed append/read
        attribution plus per-domain rollups."""
        from .operations import decode_demand_report
        return decode_demand_report(
            self._transport.get("/v1/admin/demand/feeds"), "feeds", "feed")

    def demand_readers(self) -> "DemandReport":
        """``GET /v1/admin/demand/readers`` — per-Reader request/fetch/ack
        counters."""
        from .operations import decode_demand_report
        return decode_demand_report(
            self._transport.get("/v1/admin/demand/readers"),
            "readers", "reader")

    def demand_subscriptions(self) -> "DemandReport":
        """``GET /v1/admin/demand/subscriptions`` — per-Subscription
        counters."""
        from .operations import decode_demand_report
        return decode_demand_report(
            self._transport.get("/v1/admin/demand/subscriptions"),
            "subscriptions", "subscription")

    def demand_indexes(self) -> "DemandReport":
        """``GET /v1/admin/demand/indexes`` — per-Index query counters."""
        from .operations import decode_demand_report
        return decode_demand_report(
            self._transport.get("/v1/admin/demand/indexes"),
            "indexes", "index")

    def demand_pipes(self) -> "DemandReport":
        """``GET /v1/admin/demand/pipes`` — per-Pipe drive/apply/failure
        counters."""
        from .operations import decode_demand_report
        return decode_demand_report(
            self._transport.get("/v1/admin/demand/pipes"), "pipes", "pipe")

    def hot_keys(self) -> List["HotKey"]:
        """``GET /v1/admin/demand/hot-keys`` — dominant-Key evidence
        across Feeds. A strictly ordered hot Key is never parallelized:
        the honest signal is to spread or shed load for the Key."""
        from .operations import decode_hot_keys
        return decode_hot_keys(
            self._transport.get("/v1/admin/demand/hot-keys"))

    @property
    def schemas(self):
        return self._transport.schema_registry

    def update_schema(self, resource: str, definition: str, target, schema_type, compatibility=None):
        return self._transport.schema_registry.update_schema(resource, definition, target, schema_type, compatibility)

    def get_schema(self, resource: str, target):
        return self._transport.schema_registry.get_schema(resource, target)

    def list_schemas(self):
        return self._transport.schema_registry.list_schemas()

    def check_schema_compatibility(self, resource: str, definition: str, target, schema_type):
        return self._transport.schema_registry.check_compatibility(resource, definition, target, schema_type)

    def update_schema_compatibility(self, resource: str, target, compatibility):
        return self._transport.schema_registry.update_compatibility(resource, target, compatibility)

    def link_schema(self, source_resource: str, source_target, linked_resource: str, linked_target):
        return self._transport.schema_registry.link_schema(source_resource, source_target, linked_resource, linked_target)

    def unlink_schema(self, source_resource: str, source_target, linked_resource: str, linked_target):
        return self._transport.schema_registry.unlink_schema(source_resource, source_target, linked_resource, linked_target)

    def replicate_schema_to(self, target_client: "WhitewaterClient", source_cluster: str, resource: str, target):
        entry = self.get_schema(resource, target)
        if entry is None:
            raise Refused(404, "schema.not_found", f"Schema not found for {resource}")
        return target_client.schemas.replicate_entry(entry, source_cluster)

    def remove_schema(self, resource: str, target) -> bool:
        return self._transport.schema_registry.remove_schema(resource, target)

    def refresh_schemas(self) -> None:
        self._transport.schema_registry.refresh_cache()


class StateStore:
    """A thin facade over one node-side StateStore — the durable RF3 +
    Fjall store on the Nodes is the only store; this object holds no
    rows. Declare it with named keys, then put/get/delete/iterate::

        store = (client.domain("accounts").state_store("employees")
                 .add_unique_key("passport")
                 .add_non_unique_key("department"))
        client.domain("accounts").define_state_store(store)

        store.put(b"user-1", b"profile-1",
                  named={"passport": "P111", "department": "eng"})
        store.get(b"user-1")                    # Optional[StoreRow]
        store.get_by("department", "eng").rows  # every matching row
        for row in store.iterate(): ...         # primary-key order pages
        store.clear()
        client.domain("accounts").drop_state_store("employees")

    ``add_key`` records declaration intent used by ``define()``; it does
    not mutate an already-declared store (named keys are declared at
    creation). Named-key values are typed scalars — ``str``, ``int``,
    ``bool``, ``bytes``, or ``None``; a list value carries one typed
    value per posting component.
    """

    MAX_NAMED_KEYS = MAX_NAMED_KEYS
    _declared_default_keys: Dict[str, str] = {}

    @classmethod
    def _register_default_key(cls, store_name: str, default_key: str) -> None:
        if store_name and default_key and default_key.strip():
            cls._declared_default_keys[_dotted(store_name)] = default_key

    def __init__(
        self,
        transport: Optional[Transport],
        name: str,
        key_codec=None,
        value_codec=None,
        default_key: Optional[str] = None,
        key_set_cls=None,
    ):
        from .schema_registry import is_reserved_schema_store_name
        if transport is not None and is_reserved_schema_store_name(name):
            raise ValueError("whitewater.schema.registry is an internal schema registry store; use update_schema / get_schema / list_schemas")
        self._transport = transport
        self.name = _dotted(name)
        self._named_keys: List[NamedKey] = []
        self._key_codec = codecs.require_simple_key_codec(key_codec or codecs.utf8())
        self._value_codec = value_codec or codecs.utf8()
        self._default_key = default_key
        self._key_set_cls = key_set_cls

    @staticmethod
    def named(name: str) -> "StateStore":
        """An unbound declaration builder for
        :meth:`StateStoresClient.define`."""
        return StateStore(None, name)

    def view(self, key_codec=None, value_codec=None) -> "StateStore":
        """Rebind the same store under different codecs — no wire call."""
        return StateStore(
            self._transport,
            self.name,
            key_codec or self._key_codec,
            value_codec or self._value_codec,
            default_key=self._default_key,
            key_set_cls=self._key_set_cls,
        )

    def with_default_key(self, default_key_name: str) -> "StateStore":
        """Bind the default secondary-key name used when a single ``str`` is passed to :meth:`put`."""
        if not default_key_name or not default_key_name.strip():
            raise ValueError("default_key_name must not be blank")
        self._default_key = default_key_name
        return self

    def with_key_set(self, key_set_cls) -> "StateStore":
        """Bind a :class:`StoreKeySet` subclass so ``store.put(k, v, lambda ks: ...)`` instantiates ``key_set_cls``."""
        return StateStore(
            self._transport,
            self.name,
            self._key_codec,
            self._value_codec,
            default_key=self._default_key,
            key_set_cls=key_set_cls,
        )

    def _resolve_default_key_name(self) -> str:
        if self._default_key:
            return self._default_key
        if self._named_keys:
            return self._named_keys[0].name
        return self._declared_default_keys.get(self.name, "default")

    def _encode_key(self, key: Any) -> bytes:
        if not isinstance(key, (str, bytes, bytearray, memoryview, int, bool, uuid.UUID)):
            raise TypeError(
                f"StateStore primary keys must be a simple value (str, bytes, int, bool, or UUID), not {type(key).__name__}; "
                f"class instances are supported on Feed keys, not StateStore keys"
            )
        return self._key_codec.encode(key)

    def view_types(self, key_type, value_type) -> "StateStore":
        """``view`` by Python types — ``key_type`` must be a simple key type."""
        return self.view(codecs.for_simple_key_type(key_type), codecs.for_type(value_type))

    def add_key(
        self,
        named_key: str,
        unique: bool = False,
        extractor: Optional[Extractor] = None,
    ) -> "StateStore":
        """Declare a named secondary key for ``define`` (at most
        ``MAX_NAMED_KEYS``). Non-unique keys map one value to every
        matching primary row; ``unique`` enforces one row per value.
        ``extractor`` declares how replay projects each source-Feed
        record to this key's values — required on feed-sourced stores,
        refused on manual ones."""
        if not named_key or not named_key.strip():
            raise ValueError("named key is required")
        if any(key.name == named_key for key in self._named_keys):
            raise ValueError(f"duplicate named key: {named_key}")
        if len(self._named_keys) >= self.MAX_NAMED_KEYS:
            raise ValueError(
                f"a StateStore declares at most {self.MAX_NAMED_KEYS} named keys"
            )
        self._named_keys.append(
            NamedKey(name=named_key, unique=unique, extractor=extractor)
        )
        return self

    def add_unique_key(
        self, named_key: str, extractor: Optional[Extractor] = None
    ) -> "StateStore":
        """Declare a **unique** named key — one value resolves to at
        most one primary row (``add_key(named_key, unique=True)``)."""
        return self.add_key(named_key, unique=True, extractor=extractor)

    def add_non_unique_key(
        self, named_key: str, extractor: Optional[Extractor] = None
    ) -> "StateStore":
        """Declare a **non-unique** named key — one value lists every
        matching primary row (``add_key(named_key, unique=False)``)."""
        return self.add_key(named_key, unique=False, extractor=extractor)

    @property
    def named_keys(self) -> List[NamedKey]:
        return list(self._named_keys)

    def _bound(self) -> Transport:
        if self._transport is None:
            raise ValueError(
                "unbound StateStore spec — pass it to domain.define_state_store() "
                "or get a bound facade via domain.state_store(name)"
            )
        return self._transport

    def _decode_row(self, row: StoreRow) -> StoreRow:
        return StoreRow(
            key=self._key_codec.decode(row.key) if row.key is not None else None,
            payload=self._value_codec.decode(row.payload)
            if row.payload is not None
            else None,
            applied_cursor=row.applied_cursor,
            freshness=row.freshness,
            metadata=row.metadata,
            created_at_ns=row.created_at_ns,
            updated_at_ns=row.updated_at_ns,
            update_count=row.update_count,
        )

    def _decode_rows(self, rows: StoreRows) -> StoreRows:
        return StoreRows(
            rows=[self._decode_row(row) for row in rows.rows],
            freshness=rows.freshness,
        )

    def _decode_page(self, page: StorePage) -> StorePage:
        return StorePage(
            rows=[self._decode_row(row) for row in page.rows],
            next_key=self._key_codec.decode(page.next_key)
            if page.next_key is not None
            else None,
            pinned_seq=page.pinned_seq,
            served_by=page.served_by,
        )

    # ---- data operations -------------------------------------------------

    def put(
        self,
        key,
        payload,
        named: Any = None,
        mutation_id: Optional[uuid.UUID] = None,
        metadata: Optional[Dict[str, bytes]] = None,
    ) -> MutationResult:
        """Insert or replace one row. ``named`` accepts a :class:`StoreKeySet`,
        a builder callable ``lambda k: ...``, a single ``str`` default secondary
        key value, or a ``dict``. ``metadata`` carries optional record Metadata —
        the same writer-supplied key/value bytes Feed records accept; a put
        replaces the row wholesale, so pass the metadata the row should keep."""
        if isinstance(named, AbstractStoreKeySet) or hasattr(named, "to_dict"):
            resolved_named = named.to_dict()
        elif callable(named):
            ks = (self._key_set_cls or StoreKeySet)()
            named(ks)
            resolved_named = ks.to_dict()
        elif isinstance(named, str):
            resolved_named = {self._resolve_default_key_name(): named}
        else:
            resolved_named = named
        k_bytes = self._encode_key(key)
        p_bytes = self._value_codec.encode(payload)
        self._bound().schema_registry.validate_resource_write(self.name, k_bytes, p_bytes)
        body: Dict[str, Any] = {
            "store": self.name,
            "mutation_id": str(mutation_id or uuid.uuid4()),
            "op": {
                "kind": "put_row",
                "key_base64": _wire.b64(k_bytes),
                "payload_base64": _wire.b64(p_bytes),
            },
        }
        if resolved_named:
            body["op"]["named"] = _wire.named_values(resolved_named)
        if metadata:
            body["op"]["metadata_base64"] = {
                name: _wire.b64(value) for name, value in metadata.items()
            }
        return _wire.mutation_result(
            self._bound().post("/v1/state-stores/mutate", body)
        )

    def get(
        self,
        key,
        strict: bool = False,
        wait_ms: Optional[int] = None,
    ) -> Optional[StoreRow]:
        """Primary-key read with freshness evidence on the returned row.
        ``strict`` bounded-waits for the serving replica to apply its
        committed frontier rather than answering stale."""
        body: Dict[str, Any] = {
            "store": self.name,
            "key_base64": _wire.b64(self._encode_key(key)),
            "strict": strict,
        }
        if wait_ms is not None:
            body["wait_ms"] = wait_ms
        response = self._bound().post("/v1/state-stores/lookup", body)
        if not response.get("found"):
            return None
        return StoreRow(
            key=key,
            payload=self._value_codec.decode(_wire.unb64(response["payload_base64"])),
            applied_cursor=response.get("applied_cursor"),
            freshness=_wire.store_freshness(response),
            metadata=_wire.row_metadata(response),
            created_at_ns=_wire.row_int(response, "created_at_ns"),
            updated_at_ns=_wire.row_int(response, "updated_at_ns"),
            update_count=_wire.row_int(response, "update_count"),
        )

    def get_by(
        self,
        named_key: str,
        value: Union[StoreValue, List[StoreValue]],
        limit: Optional[int] = None,
        strict: bool = False,
        wait_ms: Optional[int] = None,
    ) -> StoreRows:
        """Named-key lookup: every primary row the value points at, plus
        the serving replica's freshness evidence."""
        values = value if isinstance(value, list) else [value]
        body: Dict[str, Any] = {
            "store": self.name,
            "named_key": named_key,
            "values": [_wire.index_value(v) for v in values],
            "strict": strict,
        }
        if limit is not None:
            body["limit"] = limit
        if wait_ms is not None:
            body["wait_ms"] = wait_ms
        return self._decode_rows(_wire.store_rows(self._bound().post("/v1/state-stores/get-by", body)))

    def find(
        self,
        key,
        strict: bool = False,
        wait_ms: Optional[int] = None,
    ) -> Any:
        """Primary-key lookup returning just the decoded value — ``None``
        when the key is absent. :meth:`get` remains for the row's
        freshness/applied-cursor evidence."""
        row = self.get(key, strict=strict, wait_ms=wait_ms)
        return None if row is None else row.payload

    def find_by(
        self,
        named_key: str,
        value: StoreValue,
        strict: bool = False,
        wait_ms: Optional[int] = None,
    ) -> Any:
        """Named-key lookup returning the first matching row's decoded
        value — ``None`` on no match. :meth:`get_by` remains for every
        match plus freshness evidence."""
        rows = self.get_by(named_key, value, limit=1,
                           strict=strict, wait_ms=wait_ms)
        return rows.rows[0].payload if rows.rows else None

    def get_or_default(self, key, default) -> Any:
        """Primary lookup returning ``default`` when the key is absent —
        counters and flags become one line."""
        row = self.get(key)
        return default if row is None else row.payload

    def delete(
        self, key, mutation_id: Optional[uuid.UUID] = None
    ) -> MutationResult:
        body: Dict[str, Any] = {
            "store": self.name,
            "mutation_id": str(mutation_id or uuid.uuid4()),
            "op": {"kind": "delete_row", "key_base64": _wire.b64(self._encode_key(key))},
        }
        return _wire.mutation_result(
            self._bound().post("/v1/state-stores/mutate", body)
        )

    def page(
        self,
        after_key=None,
        limit: Optional[int] = None,
    ) -> StorePage:
        """One bounded iteration page in primary-key order — the same row
        set replica transfer serves, pinned to ``pinned_seq``."""
        body: Dict[str, Any] = {"store": self.name}
        if after_key is not None:
            body["after_key_base64"] = _wire.b64(self._encode_key(after_key))
        if limit is not None:
            body["limit"] = limit
        return self._decode_page(_wire.store_page(self._bound().post("/v1/state-stores/iterate", body)))

    def iterate(self, limit: Optional[int] = None):
        """Yield every row in primary-key order across bounded pages."""
        after: Optional[bytes] = None
        while True:
            page = self.page(after_key=after, limit=limit)
            yield from page.rows
            if page.next_key is None:
                return
            after = page.next_key

    def clear(self, mutation_id: Optional[uuid.UUID] = None) -> MutationResult:
        """Empty the store as one journaled mutation — durable and
        idempotent under ``mutation_id`` retries."""
        body: Dict[str, Any] = {
            "store": self.name,
            "mutation_id": str(mutation_id or uuid.uuid4()),
        }
        return _wire.mutation_result(
            self._bound().post("/v1/state-stores/clear", body)
        )

    def drop(self, request_id: Optional[uuid.UUID] = None) -> ControlExecution:
        """Tombstone the store: the name cannot be recreated and every
        data path refuses. Applied rows remain on replicas until reclaim."""
        body: Dict[str, Any] = {
            "commands": [
                {"command": "drop", "kind": "state_store", "name": self.name}
            ]
        }
        if request_id is not None:
            body["request_id"] = str(request_id)
        return _wire.control_execution(
            self._bound().post("/v1/admin/commands", body)
        )


def _bytes(value: Union[bytes, str]) -> bytes:
    return value.encode("utf-8") if isinstance(value, str) else bytes(value)


class StateStoresClient:
    """Collection-level StateStore operations: declaration and drop. Row
    operations live on the bound :class:`StateStore` facade returned by
    ``domain.state_store(name)``."""

    def __init__(self, transport: Transport):
        self._transport = transport

    def define(
        self,
        spec: "StateStore",
        source: Optional[str] = None,
        request_id: Optional[uuid.UUID] = None,
    ) -> "StateStore":
        """Declare ``spec`` on the Control Plane and return it bound to
        this client. ``source`` names a same-Domain Feed the store
        materializes from; omitted means a manual store. Feed-sourced
        named keys must each declare an ``extractor`` so replay can
        project typed values; extractors on a manual store are refused."""
        if not isinstance(spec, StateStore):
            raise TypeError("define() takes a StateStore spec — use StateStore.named(name)")
        from .schema_registry import is_reserved_schema_store_name
        if is_reserved_schema_store_name(spec.name):
            raise ValueError("whitewater.schema.registry is an internal schema registry store and cannot be registered directly")
        if source is None and any(key.extractor is not None for key in spec.named_keys):
            raise ValueError(
                "named-key extractors apply to feed-sourced StateStores; "
                "manual stores take named values on each put_row mutation"
            )
        if source is not None and any(key.extractor is None for key in spec.named_keys):
            raise ValueError(
                "feed-sourced named keys require an extractor "
                "(Extractor.record_key()/metadata()/json())"
            )
        command: Dict[str, Any] = {
            "command": "define_state_store",
            "name": spec.name,
            "source": {"kind": "feed", "feed": _dotted(source)}
            if source is not None
            else {"kind": "manual"},
            "named_keys": [
                {
                    "name": key.name,
                    "unique": key.unique,
                    **({"extractor": key.extractor.to_wire()}
                       if key.extractor else {}),
                }
                for key in spec.named_keys
            ],
        }
        body: Dict[str, Any] = {"commands": [command]}
        if request_id is not None:
            body["request_id"] = str(request_id)
        _wire.control_execution(self._transport.post("/v1/admin/commands", body))
        if spec.named_keys:
            StateStore._register_default_key(spec.name, spec.named_keys[0].name)
        spec._transport = self._transport
        return spec

    def drop(
        self, name: str, request_id: Optional[uuid.UUID] = None
    ) -> ControlExecution:
        return StateStore(self._transport, name).drop(request_id=request_id)
