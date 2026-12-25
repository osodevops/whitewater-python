"""Wire codec: the only place request/response shapes are interpreted.

Binary fields are base64; signed 64-bit nanoseconds are decimal strings;
UUIDs serialize as lowercase hyphenated strings; ``metadata`` values map
to ``metadata_base64`` entries. Response field names are snake_case and
arrive verbatim — the codec only lifts them into typed models.
"""

from __future__ import annotations

import base64
import uuid
from typing import Any, Dict, List, Optional

from .models import (
    AppendResult,
    ControlExecution,
    Cursor,
    FeedAppend,
    MemberPage,
    MutationResult,
    ReaderPage,
    ReaderSession,
    Record,
    ServerFeedback,
    StatementResult,
    StoreFreshness,
    StorePage,
    StoreRow,
    StoreRows,
    StoreValue,
    TemporaryFetchPage,
)


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def unb64(text: str) -> bytes:
    return base64.b64decode(text)


def append_request(
    request_id: uuid.UUID,
    writer: str,
    session_epoch: int,
    key: Optional[bytes],
    payload: bytes,
    event_time_ns: Optional[int],
    metadata: Dict[str, bytes],
) -> dict:
    body: Dict[str, Any] = {
        "request_id": str(request_id),
        "writer": writer,
        "session_epoch": session_epoch,
        "payload_base64": b64(payload),
        "metadata_base64": {k: b64(v) for k, v in metadata.items()},
    }
    if key is not None:
        body["key_base64"] = b64(key)
    if event_time_ns is not None:
        body["event_time_ns"] = str(event_time_ns)
    return body


def feedback(node: Any) -> ServerFeedback:
    node = node or {}
    return ServerFeedback(
        recommended_batch_count=node.get("recommended_batch_count", 0),
        recommended_batch_bytes=node.get("recommended_batch_bytes", 0),
        pressure=node.get("pressure", 0.0),
        retry_after_ms=node.get("retry_after_ms", 0),
        max_frame_bytes=node.get("max_frame_bytes", 0),
        hot_key=node.get("hot_key", False),
        route_epoch=node.get("route_epoch", 0),
        queue_depth=node.get("queue_depth", 0),
        commit_latency_us=node.get("commit_latency_us", 0),
    )


def append_result(node: dict) -> AppendResult:
    return AppendResult(
        message_id=uuid.UUID(node["message_id"]),
        cursor=Cursor(node["cursor"]),
        deduplicated=bool(node.get("deduplicated", False)),
        feedback=feedback(node.get("feedback")),
    )


def record(node: dict) -> Record:
    return Record(
        cursor=Cursor(node["cursor"]),
        message_id=uuid.UUID(node["message_id"]),
        producer_id=uuid.UUID(node["producer_id"]),
        sequence=node["sequence"],
        event_time_ns=int(node["event_time_ns"]),
        ingest_time_ns=int(node["ingest_time_ns"]),
        key=unb64(node["key_base64"]) if node.get("key_base64") is not None else None,
        payload=unb64(node["payload_base64"]),
        metadata={k: unb64(v) for k, v in (node.get("metadata_base64") or {}).items()},
    )


def records(node: Any) -> List[Record]:
    return [record(item) for item in node] if isinstance(node, list) else []


def reader_session(node: dict) -> ReaderSession:
    return ReaderSession(
        reader_id=uuid.UUID(node["reader_id"]),
        feed_id=uuid.UUID(node["feed_id"]),
        session_epoch=node["session_epoch"],
        capacity=node.get("capacity", 0),
        delivered_cursor=Cursor.of(node.get("delivered_cursor")),
        acknowledged_cursor=Cursor.of(node.get("acknowledged_cursor")),
    )


def reader_page(node: dict) -> ReaderPage:
    return ReaderPage(
        records=records(node.get("records")),
        delivered_cursor=Cursor.of(node.get("delivered_cursor")),
        acknowledged_cursor=Cursor.of(node.get("acknowledged_cursor")),
        recommended_capacity=node.get("recommended_capacity", 0),
        retry_after_ms=node.get("retry_after_ms", 0),
    )


def control_execution(node: dict) -> ControlExecution:
    return ControlExecution(
        request_id=uuid.UUID(node["request_id"]),
        revision=node["revision"],
        authority=node["authority"],
        warning=node.get("warning") or "",
        results=[
            StatementResult(
                statement=item.get("statement", ""),
                message=item.get("message", ""),
                data=item.get("data") or {},
            )
            for item in node.get("results") or []
        ],
    )


def member_page(node: dict) -> MemberPage:
    positions = node.get("positions") or {}
    return MemberPage(
        records=records(node.get("records")),
        cursor=Cursor.of(node.get("cursor")),
        positions={k: str(v) for k, v in positions.items()},
        ownership_epoch=node.get("ownership_epoch", 0),
    )


def feed_append_request(feed: str, record: FeedAppend) -> dict:
    body: Dict[str, Any] = {
        "request_id": str(record.request_id),
        "feed": feed,
        "writer_session_id": str(record.writer_session_id),
        "writer_epoch": record.writer_epoch,
        "sequence": record.sequence,
        "key_base64": b64(record.key if record.key is not None else b""),
        "payload_base64": b64(record.payload),
        "metadata_base64": {k: b64(v) for k, v in record.metadata.items()},
    }
    if record.event_time_ns is not None:
        body["event_time_ns"] = str(record.event_time_ns)
    return body


def temporary_fetch_page(node: dict) -> TemporaryFetchPage:
    return TemporaryFetchPage(
        records=records(node.get("records")),
        next_cursor=Cursor.of(node.get("next_cursor")),
    )


def index_value(value: StoreValue) -> dict:
    """One typed StateStore/Index value for the wire. ``None`` maps to
    ``null`` — check ``bool`` before ``int`` (``bool`` is an ``int``)."""
    if value is None:
        return {"kind": "null"}
    if isinstance(value, bool):
        return {"kind": "bool", "value": value}
    if isinstance(value, int):
        return {"kind": "i64", "value": value}
    if isinstance(value, str):
        return {"kind": "text", "value": value}
    if isinstance(value, (bytes, bytearray)):
        return {"kind": "bytes", "value_base64": b64(bytes(value))}
    raise TypeError(f"unsupported StateStore value type: {type(value).__name__}")


def named_values(named: Dict[str, Any]) -> List[dict]:
    """``{"department": "eng", "composite": [v1, v2]}`` -> the mutation's
    ``named`` entries; a list value carries one typed value per posting
    component."""
    entries: List[dict] = []
    for name, value in (named or {}).items():
        values = value if isinstance(value, list) else [value]
        entries.append({"name": name, "values": [index_value(v) for v in values]})
    return entries


def mutation_result(body: dict) -> MutationResult:
    return MutationResult(
        store_id=uuid.UUID(body["store_id"]),
        mutation_id=uuid.UUID(body["mutation_id"]),
        sequence=body["sequence"],
        deduplicated=body.get("deduplicated", False),
    )


def store_freshness(body: dict) -> StoreFreshness:
    return StoreFreshness(
        applied_seq=body["applied_seq"],
        committed_seq=body["committed_seq"],
        behind=body.get("behind", False),
        served_by=body.get("served_by", ""),
    )


def row_metadata(node: dict):
    raw = node.get("metadata_base64")
    if not isinstance(raw, dict):
        return None
    return {name: unb64(value) for name, value in raw.items() if isinstance(value, str)}


def row_int(node: dict, field: str) -> int:
    value = node.get(field)
    if value is None:
        return 0
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def store_row(node: dict) -> StoreRow:
    return StoreRow(
        key=unb64(node["key_base64"]),
        payload=unb64(node["payload_base64"]),
        applied_cursor=node.get("applied_cursor"),
        metadata=row_metadata(node),
        created_at_ns=row_int(node, "created_at_ns"),
        updated_at_ns=row_int(node, "updated_at_ns"),
        update_count=row_int(node, "update_count"),
    )


def store_rows(body: dict) -> StoreRows:
    freshness = store_freshness(body)
    rows = [
        StoreRow(
            key=row.key,
            payload=row.payload,
            applied_cursor=row.applied_cursor,
            freshness=freshness,
            metadata=row.metadata,
            created_at_ns=row.created_at_ns,
            updated_at_ns=row.updated_at_ns,
            update_count=row.update_count,
        )
        for row in (store_row(node) for node in body.get("rows", []))
    ]
    return StoreRows(rows=rows, freshness=freshness)


def store_page(body: dict) -> StorePage:
    return StorePage(
        rows=[store_row(node) for node in body.get("rows", [])],
        next_key=unb64(body["next_key_base64"]) if body.get("next_key_base64") else None,
        pinned_seq=body.get("pinned_seq", 0),
        served_by=body.get("served_by", ""),
    )

import struct
import zlib

FRAMES_MEDIA_TYPE = "application/vnd.whitewater.frames"


def encode_append_frame_page(
    writer: str,
    session_epoch: int,
    compression: bool,
    records: List[dict],
) -> Optional[bytes]:
    """Encode records into an FSA1 binary append page, or None if a non-UUID request_id is present."""
    wb = writer.encode("utf-8")
    out = bytearray(struct.pack(">I", len(records)))
    for r in records:
        rid = r.get("request_id")
        if isinstance(rid, uuid.UUID):
            rid_bytes = rid.bytes
        else:
            try:
                rid_bytes = uuid.UUID(str(rid)).bytes
            except (ValueError, TypeError, AttributeError):
                return None
        ev = r.get("event_time_ns")
        flags = (0x01 if ev is not None else 0) | (0x02 if compression else 0)
        key = r.get("key")
        key_bytes = key if key is not None else b""
        payload = r["payload"]
        meta = r.get("metadata") or {}
        body = bytearray()
        body.extend(b"FSA1")
        body.extend(struct.pack(">H", len(wb)))
        body.extend(wb)
        body.extend(rid_bytes)
        body.extend(struct.pack(">QB", session_epoch, flags))
        if ev is not None:
            body.extend(struct.pack(">q", int(ev)))
        body.extend(struct.pack(">I", len(key_bytes)))
        body.extend(key_bytes)
        body.extend(struct.pack(">I", len(payload)))
        body.extend(payload)
        meta_items = sorted(meta.items(), key=lambda kv: kv[0])
        body.extend(struct.pack(">H", len(meta_items)))
        for k, v in meta_items:
            kb = k.encode("utf-8")
            body.extend(struct.pack(">HI", len(kb), len(v)))
            body.extend(kb)
            body.extend(v)
        crc = zlib.crc32(body) & 0xFFFFFFFF
        out.extend(struct.pack(">I", len(body)))
        out.extend(body)
        out.extend(struct.pack(">I", crc))
    return bytes(out)


def decode_batch_response_frames(body: bytes, route_epoch: int) -> tuple:
    """Decode an FSB1 binary batch append reply into (List[AppendResult], ServerFeedback)."""
    if len(body) < 41 or body[:4] != b"FSB1":
        raise ValueError("invalid FSB1 batch response")
    count, rec_cnt, rec_bytes, pressure, retry_ms, max_frame, hot_key_b = struct.unpack(
        ">IIIdQQB", body[4:41]
    )
    fb = ServerFeedback(
        recommended_batch_count=rec_cnt,
        recommended_batch_bytes=rec_bytes,
        pressure=pressure,
        retry_after_ms=retry_ms,
        max_frame_bytes=max_frame,
        hot_key=bool(hot_key_b),
        route_epoch=route_epoch,
    )
    pos = 41
    results: List[AppendResult] = []
    for _ in range(count):
        if len(body) - pos < 20:
            raise ValueError("truncated FSB1 result")
        msg_id = uuid.UUID(bytes=body[pos : pos + 16])
        pos += 16
        dedup = bool(body[pos])
        item_hot = bool(body[pos + 1])
        cur_len = struct.unpack(">H", body[pos + 2 : pos + 4])[0]
        pos += 4
        if len(body) - pos < cur_len:
            raise ValueError("truncated FSB1 cursor")
        cursor = Cursor(body[pos : pos + cur_len].decode("utf-8"))
        pos += cur_len
        item_fb = ServerFeedback(
            recommended_batch_count=fb.recommended_batch_count,
            recommended_batch_bytes=fb.recommended_batch_bytes,
            pressure=fb.pressure,
            retry_after_ms=fb.retry_after_ms,
            max_frame_bytes=fb.max_frame_bytes,
            hot_key=item_hot,
            route_epoch=route_epoch,
        )
        results.append(AppendResult(message_id=msg_id, cursor=cursor, deduplicated=dedup, feedback=item_fb))
    if pos != len(body):
        raise ValueError("trailing bytes in FSB1 response")
    return results, fb


def decode_append_frame_page_to_dict(raw: bytes) -> dict:
    """Decode an FSA1 binary page into the JSON dict shape (used by FakeRiverbed & test stubs)."""
    if len(raw) < 4:
        raise ValueError("truncated FSA1 page")
    count = struct.unpack(">I", raw[:4])[0]
    pos = 4
    records = []
    for _ in range(count):
        body_len = struct.unpack(">I", raw[pos : pos + 4])[0]
        pos += 4
        fb = raw[pos : pos + body_len]
        pos += body_len
        crc = struct.unpack(">I", raw[pos : pos + 4])[0]
        pos += 4
        if (zlib.crc32(fb) & 0xFFFFFFFF) != crc:
            raise ValueError("corrupt FSA1 checksum")
        p = 0
        if fb[:4] != b"FSA1":
            raise ValueError("not an FSA1 frame")
        p += 4
        w_len = struct.unpack(">H", fb[p : p + 2])[0]
        p += 2
        writer = fb[p : p + w_len].decode("utf-8")
        p += w_len
        req_id = str(uuid.UUID(bytes=fb[p : p + 16]))
        p += 16
        epoch, flags = struct.unpack(">QB", fb[p : p + 9])
        p += 9
        rec: Dict[str, Any] = {"request_id": req_id, "writer": writer, "session_epoch": epoch}
        if flags & 0x01:
            ev = struct.unpack(">q", fb[p : p + 8])[0]
            p += 8
            rec["event_time_ns"] = str(ev)
        if flags & 0x02:
            rec["use_compression"] = True
        k_len = struct.unpack(">I", fb[p : p + 4])[0]
        p += 4
        if k_len > 0:
            rec["key_base64"] = b64(fb[p : p + k_len])
        p += k_len
        p_len = struct.unpack(">I", fb[p : p + 4])[0]
        p += 4
        rec["payload_base64"] = b64(fb[p : p + p_len])
        p += p_len
        m_count = struct.unpack(">H", fb[p : p + 2])[0]
        p += 2
        meta = {}
        for _m in range(m_count):
            n_len, v_len = struct.unpack(">HI", fb[p : p + 6])
            p += 6
            name = fb[p : p + n_len].decode("utf-8")
            p += n_len
            meta[name] = b64(fb[p : p + v_len])
            p += v_len
        rec["metadata_base64"] = meta
        records.append(rec)
    return {"records": records}


def encode_batch_response_frames(reply: dict) -> bytes:
    """Encode a JSON append-batch reply dict as FSB1 binary bytes."""
    results = reply.get("results") or []
    fb = reply.get("feedback") or {}
    out = bytearray(
        struct.pack(
            ">4sIIIdQQB",
            b"FSB1",
            len(results),
            int(fb.get("recommended_batch_count") or 0),
            int(fb.get("recommended_batch_bytes") or 0),
            float(fb.get("pressure") or 0.0),
            int(fb.get("retry_after_ms") or 0),
            int(fb.get("max_frame_bytes") or 0),
            1 if fb.get("hot_key") else 0,
        )
    )
    for item in results:
        mid = uuid.UUID(str(item.get("message_id") or "00000000-0000-0000-0000-000000000000")).bytes
        cur = str(item.get("cursor") or "").encode("utf-8")
        out.extend(mid)
        out.extend(
            struct.pack(
                ">BBH",
                1 if item.get("deduplicated") else 0,
                1 if (item.get("feedback") or {}).get("hot_key") else 0,
                len(cur),
            )
        )
        out.extend(cur)
    return bytes(out)
