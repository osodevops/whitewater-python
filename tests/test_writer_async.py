"""FeedWriter.write()/write_event() — the always-async coalesced write
path. Mirrors the Java FeedWriter tests: per-record futures resolve on
majority commit, the daemon sender coalesces queued writes into one
append-batch, StaleSession reopens resubmit identical request ids, and
a short-covering reply fails the batch whole."""

import json
import threading
import time
import uuid

import pytest

from whitewater import FeedEvent, WhitewaterClient
from whitewater.errors import WhitewaterError

from test_feed import (
    Order,
    client,
    last_body,
    order_payload,
    stub,  # noqa: F401 — pytest fixtures
)


def _writer(client):
    return client.domain("orders").feed("events", value_type=Order).writer("ingest")


def _bodies(state, path):
    return [
        json.loads(b)
        for p, b in zip(state["paths"], state["bodies"])
        if p == path
    ]


def test_write_coalesces_into_one_batch(stub, client):
    writer = _writer(client).linger(0.05)
    futures = [
        writer.write("order-%d" % i, Order("order-%d" % i, i))
        for i in range(3)
    ]
    results = [f.result(timeout=5) for f in futures]
    assert all(r.message_id for r in results)

    batches = _bodies(stub, "/v1/writers/append-batch")
    assert len(batches) == 1, "queued writes coalesced into one commit"
    assert len(batches[0]["records"]) == 3
    for record in batches[0]["records"]:
        assert record["request_id"], "stable request id pinned at enqueue"
    writer.close()


def test_write_splits_on_max_batch_records(stub, client):
    writer = _writer(client).linger(1.0).max_batch_records(2)
    futures = [
        writer.write("order-%d" % i, Order("o", i)) for i in range(3)
    ]
    for f in futures:
        f.result(timeout=5)
    sizes = [
        len(b["records"]) for b in _bodies(stub, "/v1/writers/append-batch")
    ]
    assert sizes == [2, 1]
    writer.close()


def test_write_callback_receives_result(stub, client):
    writer = _writer(client)
    seen = []
    done = threading.Event()

    def on_result(result, error):
        seen.append((result, error))
        done.set()

    future = writer.write("order-1", Order("order-1", 9), callback=on_result)
    future.result(timeout=5)
    assert done.wait(2)
    result, error = seen[0]
    assert error is None and result.message_id
    writer.close()


def test_write_event_pins_request_id(stub, client):
    writer = _writer(client)
    rid = uuid.UUID("019a0000-0000-7000-8000-0000000000dd")
    future = writer.write_event(
        FeedEvent("order-1", Order("order-1", 1), request_id=rid)
    )
    future.result(timeout=5)
    sent = last_body(stub, "/v1/writers/append-batch")
    assert sent["records"][0]["request_id"] == str(rid)
    writer.close()


def test_stale_session_reopens_and_resubmits_same_ids(stub, client):
    stub["batch_script"] = [(409, {"error": "fenced", "code": "stale_epoch"})]
    writer = _writer(client)
    result = writer.write("order-1", Order("order-1", 1)).result(timeout=5)
    assert result.message_id

    batches = _bodies(stub, "/v1/writers/append-batch")
    assert len(batches) == 2, "resubmitted after reopen"
    first = batches[0]["records"][0]["request_id"]
    second = batches[1]["records"][0]["request_id"]
    assert first == second, "stable request id survives the reopen"
    writer.close()


def test_unavailable_retries_then_succeeds(stub, client):
    stub["batch_script"] = [(503, {"error": "down", "code": "unavailable"})]
    writer = _writer(client)
    result = writer.write("order-1", Order("order-1", 1)).result(timeout=5)
    assert result.message_id
    assert len(_bodies(stub, "/v1/writers/append-batch")) == 2
    writer.close()


def test_refusal_fails_every_pending_write(stub, client):
    stub["batch_script"] = [
        (400, {"error": "bad record", "code": "refused"}),
        (400, {"error": "bad record", "code": "refused"}),
    ]
    writer = _writer(client).linger(0.05)
    futures = [
        writer.write("order-1", Order("o", i)) for i in range(2)
    ]
    for f in futures:
        with pytest.raises(WhitewaterError):
            f.result(timeout=5)
    writer.close()


def test_short_covering_reply_fails_the_batch(stub, client):
    # Reply covers one record of the two submitted.
    stub["batch_script"] = [
        (200, {"results": [{"message_id": "019a0000-0000-7000-8000-0000000000ab", "cursor": "c1",
                            "deduplicated": False}], "feedback": {}}),
    ]
    writer = _writer(client).linger(0.05)
    futures = [
        writer.write("order-1", Order("o", i)) for i in range(2)
    ]
    for f in futures:
        with pytest.raises(WhitewaterError, match="cover every record"):
            f.result(timeout=5)
    writer.close()


def test_close_flushes_queued_writes(stub, client):
    writer = _writer(client).linger(30.0)  # linger far beyond the test
    future = writer.write("order-1", Order("order-1", 1))
    writer.close()  # must flush without waiting out the linger
    assert future.result(timeout=5).message_id
    assert len(_bodies(stub, "/v1/writers/append-batch")) == 1


def test_write_after_close_fails(stub, client):
    writer = _writer(client)
    writer.close()
    with pytest.raises(WhitewaterError, match="writer closed"):
        writer.write("order-1", Order("order-1", 1)).result(timeout=5)
