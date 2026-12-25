"""Tests for native asyncio AsyncWhitewaterClient."""

import asyncio
import pytest
import whitewater
from whitewater import AsyncWhitewaterClient
from whitewater.testing import FakeRiverbed

from test_routing_defaults import TEST_CA_PEM


def test_async_client_write_read_ack_and_binary_route_refresh():
    async def run():
        with FakeRiverbed() as fake:
            async with AsyncWhitewaterClient("test-key", fake.endpoints) as client:
                assert await client.healthy()
                feed = client.domain("orders").feed(
                    "events", value_codec=whitewater.codecs.json_()
                )
                async with await feed.writer("ingest") as writer:
                    assert await writer.raw.refresh_routes() == 1
                    fake.set_route_epoch(3)
                    batch = await writer.append_batch([("k1", {"n": 1}), ("k2", {"n": 2})])
                    assert len(batch.results) == 2
                    assert fake.binary_append_batches == 1
                    assert writer.raw.route_epoch == 3
                    single = await writer.append("k3", {"n": 3})
                    assert single.cursor is not None

                temp = await feed.temporary_fetch(limit=10)
                assert len(temp.records) == 3

                async with await feed.reader("audit", capacity=10) as reader:
                    seen = []
                    async for page in reader.pages(limit=2):
                        seen.extend((k, v) for k, v, _rec in page)
                    assert seen == [("k1", {"n": 1}), ("k2", {"n": 2}), ("k3", {"n": 3})]

    asyncio.run(run())


def test_async_client_custom_tls_ca_validation():
    async def run():
        async with AsyncWhitewaterClient(
            "k", ["https://localhost:7371"], tls_ca_pem=TEST_CA_PEM
        ) as client:
            assert client is not None
        with pytest.raises(ValueError):
            AsyncWhitewaterClient("k", ["https://localhost:7371"], tls_ca_pem="invalid")
        with pytest.raises(ValueError):
            AsyncWhitewaterClient(
                "k", ["https://localhost:7371"], tls_ca_cert_path="/nonexistent/ca.pem"
            )

    asyncio.run(run())
