"""End-to-end walkthrough of the Whitewater Schema Registry
(``whitewater.schema.registry``):

- Associating JSON Schema, Avro, and Protobuf schemas with Feeds (key & message)
  and StateStores
- Automatic client-side validation on synchronous ``append``, asynchronous
  ``write``, and ``StateStore.put`` — showing where ``SchemaValidation`` errors
  surface
- ``BACKWARD``, ``FORWARD``, and ``FULL`` schema evolution compatibility checks
- Sharing a schema across Feeds with read-only linked targets (``link_schema``)

Run against a local Riverbed (ports 7371–7373):

    python examples/work_with_schemas.py
"""

import json

from whitewater import (
    SchemaCompatibility,
    SchemaTarget,
    SchemaType,
    SchemaValidation,
    StateStore,
    WhitewaterClient,
)

client = WhitewaterClient(
    api_key="whitewater-local-development-admin-key",
    endpoints=[
        "http://localhost:7371",
        "http://localhost:7372",
        "http://localhost:7373",
    ],
)

shop = client.create_domain("shop")
shop.create_feed("orders")
shop.create_feed("invoices")
orders = shop.feed("orders")
invoices = shop.feed("invoices")
customers = shop.define_state_store(StateStore.named("customers"))

# 1. Invalid schema definition is rejected immediately on registration
try:
    client.update_schema(
        "shop.orders", "{not-valid-json", SchemaTarget.MESSAGE, SchemaType.JSON
    )
except SchemaValidation as err:
    print("Caught invalid schema definition:", err.violations)

# 2. Register JSON Schema on shop.orders (both KEY and MESSAGE)
client.update_schema(
    "shop.orders",
    json.dumps({"type": "string", "pattern": "^ord-[0-9]+$"}),
    SchemaTarget.KEY,
    SchemaType.JSON,
)
order_entry = client.update_schema(
    "shop.orders",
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
    SchemaCompatibility.BACKWARD,
)
print(f"Registered {order_entry.key} v{order_entry.version}")

# 3. Produce valid & invalid records (sync append + async write)
writer = orders.writer("order-ingest")
try:
    writer.append("ord-100", json.dumps({"orderId": "ord-100", "total": 49.95}))

    try:
        writer.append("bad-key", json.dumps({"orderId": "ord-101", "total": 10}))
    except SchemaValidation as err:
        print("Caught invalid key on append:", err.violations)

    try:
        writer.append("ord-102", json.dumps({"orderId": "ord-102", "total": -5}))
    except SchemaValidation as err:
        print("Caught invalid message on append:", err.violations)

    # Async write(): invalid record fails its Future without poisoning the batch
    bad_future = writer.write("ord-103", json.dumps({"orderId": "ord-103"}))
    good_future = writer.write("ord-104", json.dumps({"orderId": "ord-104", "total": 120}))
    try:
        bad_future.result(timeout=5.0)
    except SchemaValidation as err:
        print("Caught invalid async write on result():", err.violations)
    print("Valid async write committed:", good_future.result(timeout=5.0).message_id)
finally:
    writer.close()

# 4. Avro schema on shop.invoices + BACKWARD / FORWARD / FULL compatibility
avro_v1 = json.dumps(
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
    "shop.invoices",
    avro_v1,
    SchemaTarget.MESSAGE,
    SchemaType.AVRO,
    SchemaCompatibility.BACKWARD,
)

avro_add_req_no_default = json.dumps(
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
print(
    "Avro BACKWARD check (new required field without default):",
    client.check_schema_compatibility(
        "shop.invoices", avro_add_req_no_default, SchemaTarget.MESSAGE, SchemaType.AVRO
    ),
)

client.update_schema_compatibility(
    "shop.invoices", SchemaTarget.MESSAGE, SchemaCompatibility.FORWARD
)
avro_drop_amount = json.dumps(
    {
        "type": "record",
        "name": "Invoice",
        "fields": [{"name": "id", "type": "string"}],
    }
)
print(
    "Avro FORWARD check (dropping required field):",
    client.check_schema_compatibility(
        "shop.invoices", avro_drop_amount, SchemaTarget.MESSAGE, SchemaType.AVRO
    ),
)

client.update_schema_compatibility(
    "shop.invoices", SchemaTarget.MESSAGE, SchemaCompatibility.FULL
)
avro_good_v2 = json.dumps(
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
inv_v2 = client.update_schema(
    "shop.invoices",
    avro_good_v2,
    SchemaTarget.MESSAGE,
    SchemaType.AVRO,
    SchemaCompatibility.FULL,
)
print(f"Evolved {inv_v2.key} to v{inv_v2.version}")

# 5. Protobuf schema on StateStore shop.customers
proto_v1 = """syntax = "proto3";
message Customer {
  string id = 1;
  string email = 2;
  int32 tier = 3;
}"""
client.update_schema(
    "shop.customers", proto_v1, SchemaTarget.MESSAGE, SchemaType.PROTOBUF
)
customers.put("cust-1", json.dumps({"id": "cust-1", "email": "alice@example.com", "tier": 2}))
try:
    customers.put("cust-2", json.dumps({"id": "cust-2", "tier": "not-an-int"}))
except SchemaValidation as err:
    print("Caught invalid StateStore.put payload:", err.violations)

# 6. Read-only linked schema across feeds
audit = client.create_domain("audit")
audit.create_feed("orders")
linked = client.link_schema(
    "shop.orders", SchemaTarget.MESSAGE, "audit.orders", SchemaTarget.MESSAGE
)
print(f"Linked read-only schema {linked.key} -> {linked.source_key}")
