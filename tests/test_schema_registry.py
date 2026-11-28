import json
import pytest

from whitewater import (
    FakeRiverbed,
    SchemaCompatibility,
    SchemaTarget,
    SchemaType,
    SchemaValidation,
    StateStore,
)


@pytest.fixture
def riverbed():
    with FakeRiverbed() as fake:
        yield fake


@pytest.fixture
def client(riverbed):
    return riverbed.client()


def test_internal_schema_registry_store_rejected_directly(client):
    ww = client.create_domain("whitewater")
    with pytest.raises(ValueError):
        ww.state_store("schema.registry")
    with pytest.raises(ValueError):
        ww.define_state_store(StateStore.named("schema.registry"))


def test_feed_key_and_message_schemas_validate_sync_and_async_writes(client):
    orders = client.create_domain("orders")
    orders.create_feed("events")
    feed = orders.feed("events")

    client.update_schema(
        "orders.events",
        json.dumps({"type": "string", "pattern": "^ord-"}),
        SchemaTarget.KEY,
        SchemaType.JSON,
    )
    entry = client.update_schema(
        "orders.events",
        json.dumps(
            {
                "type": "object",
                "required": ["orderId", "total"],
                "properties": {
                    "orderId": {"type": "string"},
                    "total": {"type": "number", "minimum": 0},
                },
                "additionalProperties": False,
            }
        ),
        SchemaTarget.MESSAGE,
        SchemaType.JSON,
    )
    assert entry.key == "orders.events|message"
    assert entry.version == 1

    writer = feed.writer("ingest")
    try:
        res = writer.append("ord-1", json.dumps({"orderId": "ord-1", "total": 42}))
        assert res.message_id is not None

        with pytest.raises(SchemaValidation):
            writer.append("bad-key", json.dumps({"orderId": "ord-1", "total": 42}))

        with pytest.raises(SchemaValidation):
            writer.append("ord-2", json.dumps({"orderId": "ord-2", "total": -1}))

        # Async write returns a Future holding SchemaValidation without poisoning batch
        bad_fut = writer.write("ord-3", json.dumps({"orderId": "ord-3"}))
        with pytest.raises(SchemaValidation):
            bad_fut.result(timeout=5.0)

        ok_fut = writer.write("ord-4", json.dumps({"orderId": "ord-4", "total": 99}))
        assert ok_fut.result(timeout=5.0).message_id is not None
    finally:
        writer.close()


def test_state_store_put_and_compatibility_evolution(client):
    shop = client.create_domain("shop")
    store = shop.define_state_store(StateStore.named("customers"))

    client.update_schema(
        "shop.customers",
        'syntax = "proto3";\nmessage Customer {\n  string id = 1;\n  int32 tier = 2;\n}',
        SchemaTarget.Message,
        SchemaType.Protobuf,
    )

    store.put("c1", json.dumps({"id": "c1", "tier": 2}))
    with pytest.raises(SchemaValidation):
        store.put("c2", json.dumps({"id": "c2", "tier": "wrong"}))

    # Incompatible evolution rejected
    with pytest.raises(SchemaValidation):
        client.update_schema(
            "shop.customers",
            'syntax = "proto3";\nmessage Customer {\n  string id = 1;\n  string tier = 2;\n}',
            SchemaTarget.Message,
            SchemaType.Protobuf,
        )

    # Compatible evolution increments version
    v2 = client.update_schema(
        "shop.customers",
        'syntax = "proto3";\nmessage Customer {\n  string id = 1;\n  int32 tier = 2;\n  string email = 3;\n}',
        SchemaTarget.Message,
        SchemaType.Protobuf,
        SchemaCompatibility.BACKWARD,
    )
    assert v2.version == 2



def test_avro_validation_and_backward_forward_full_compatibility(client):
    billing = client.create_domain("billing")
    billing.create_feed("invoices")
    feed = billing.feed("invoices")

    v1 = json.dumps(
        {
            "type": "record",
            "name": "Invoice",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "amount", "type": "long"},
            ],
        }
    )
    client.update_schema(
        "billing.invoices", v1, SchemaTarget.MESSAGE, SchemaType.AVRO, SchemaCompatibility.BACKWARD
    )

    add_req = json.dumps(
        {
            "type": "record",
            "name": "Invoice",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "amount", "type": "long"},
                {"name": "currency", "type": "string"},
            ],
        }
    )
    assert not client.check_schema_compatibility(
        "billing.invoices", add_req, SchemaTarget.MESSAGE, SchemaType.AVRO
    ).compatible

    # Switch to FORWARD: adding a required field is forward-compatible, but dropping 'amount' fails
    client.update_schema_compatibility(
        "billing.invoices", SchemaTarget.MESSAGE, SchemaCompatibility.FORWARD
    )
    assert client.check_schema_compatibility(
        "billing.invoices", add_req, SchemaTarget.MESSAGE, SchemaType.AVRO
    ).compatible

    drop_amount = json.dumps(
        {
            "type": "record",
            "name": "Invoice",
            "fields": [{"name": "id", "type": "string"}],
        }
    )
    assert not client.check_schema_compatibility(
        "billing.invoices", drop_amount, SchemaTarget.MESSAGE, SchemaType.AVRO
    ).compatible

    # Switch to FULL: adding a field with a default succeeds
    client.update_schema_compatibility(
        "billing.invoices", SchemaTarget.MESSAGE, SchemaCompatibility.FULL
    )
    good_full = json.dumps(
        {
            "type": "record",
            "name": "Invoice",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "amount", "type": "long"},
                {"name": "currency", "type": "string", "default": "EUR"},
            ],
        }
    )
    v2 = client.update_schema(
        "billing.invoices", good_full, SchemaTarget.MESSAGE, SchemaType.AVRO, SchemaCompatibility.FULL
    )
    assert v2.version == 2

    writer = feed.writer("w")
    try:
        writer.append("k1", json.dumps({"id": "inv-1", "amount": 500}))
        with pytest.raises(SchemaValidation):
            writer.append("k2", json.dumps({"id": "inv-2", "amount": "bad"}))
        with pytest.raises(SchemaValidation):
            writer.append("k3", json.dumps({"id": "inv-3", "amount": 10, "extra": 1}))
    finally:
        writer.close()


def test_cache_hit_and_ttl_expiry_picks_up_new_schema_version(riverbed, client):
    import time

    ops = client.create_domain("ops")
    ops.create_feed("metrics")

    v1 = json.dumps(
        {
            "type": "object",
            "required": ["host"],
            "properties": {"host": {"type": "string"}, "cpu": {"type": "number"}},
            "additionalProperties": False,
        }
    )
    client.update_schema(
        "ops.metrics", v1, SchemaTarget.MESSAGE, SchemaType.JSON, SchemaCompatibility.NONE
    )

    with riverbed.client() as producer:
        producer.schemas.set_cache_ttl(60.0)
        writer = producer.domain("ops").feed("metrics").writer("p1")
        try:
            before = producer.schemas.lookup_count
            writer.append("k1", json.dumps({"host": "n1"}))
            after_first = producer.schemas.lookup_count
            assert after_first == before + 2

            # Subsequent writes within TTL use in-memory cache with 0 remote lookups
            writer.append("k2", json.dumps({"host": "n2"}))
            writer.append("k3", json.dumps({"host": "n3"}))
            assert producer.schemas.lookup_count == after_first

            # Admin evolves schema to v2 requiring 'cpu'
            v2 = json.dumps(
                {
                    "type": "object",
                    "required": ["host", "cpu"],
                    "properties": {"host": {"type": "string"}, "cpu": {"type": "number"}},
                    "additionalProperties": False,
                }
            )
            evolved = client.update_schema(
                "ops.metrics", v2, SchemaTarget.MESSAGE, SchemaType.JSON, SchemaCompatibility.NONE
            )
            assert evolved.version == 2

            # Wait for 40ms TTL to expire
            producer.schemas.set_cache_ttl(0.0)

            # Next write checks for new version and enforces v2
            with pytest.raises(SchemaValidation):
                writer.append("k4", json.dumps({"host": "n4"}))
            writer.append("k4", json.dumps({"host": "n4", "cpu": 0.8}))
        finally:
            writer.close()



def test_read_only_linked_targets_and_cross_cluster_replication(client):
    client.create_domain("common")
    billing = client.create_domain("billing")
    billing.create_feed("orders")

    v1 = json.dumps(
        {
            "type": "object",
            "required": ["orderId"],
            "properties": {"orderId": {"type": "string"}, "total": {"type": "number"}},
            "additionalProperties": False,
        }
    )
    client.update_schema(
        "common.order", v1, SchemaTarget.MESSAGE, SchemaType.JSON, SchemaCompatibility.NONE
    )
    linked = client.link_schema(
        "common.order", SchemaTarget.MESSAGE, "billing.orders", SchemaTarget.MESSAGE
    )
    assert linked.read_only is True
    assert linked.source_key == "common.order|message"

    with pytest.raises(SchemaValidation):
        client.update_schema("billing.orders", v1, SchemaTarget.MESSAGE, SchemaType.JSON)

    v2 = json.dumps(
        {
            "type": "object",
            "required": ["orderId", "total"],
            "properties": {"orderId": {"type": "string"}, "total": {"type": "number"}},
            "additionalProperties": False,
        }
    )
    client.update_schema(
        "common.order", v2, SchemaTarget.MESSAGE, SchemaType.JSON, SchemaCompatibility.NONE
    )
    assert client.get_schema("billing.orders", SchemaTarget.MESSAGE).version == 2

    with FakeRiverbed() as dr_riverbed, dr_riverbed.client() as dr_client:
        replica = client.replicate_schema_to(
            dr_client, "prod-eu", "billing.orders", SchemaTarget.MESSAGE
        )
        assert replica.read_only is True
        assert replica.source_cluster == "prod-eu"
        assert replica.version == 2
        with pytest.raises(SchemaValidation):
            dr_client.update_schema("billing.orders", v1, SchemaTarget.MESSAGE, SchemaType.JSON)
