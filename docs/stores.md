# StateStore — coding guide

There is exactly one store: the **node-side StateStore** — durable,
RF3-replicated, Fjall-backed, and queryable from any Node. The SDK's
`StateStore` is a thin facade over it: it holds no rows, keeps no local
projection, and every operation is an HTTP call with freshness evidence.

## Declaring

Stores live inside Domains like Feeds do — declare through the Domain
handle and every name resolves inside it:

```python
accounts = client.domain("accounts")    # or client.create_domain("accounts")
store = (accounts.state_store("employees")
         .add_unique_key("passport")   # one row per value
         .add_non_unique_key("department"))             # value -> many rows

accounts.define_state_store(store)           # declares on the Control Plane
                                             # and returns it bound
```

`add_unique_key`/`add_non_unique_key` record declaration intent used by `define` — named keys are
declared at creation; at most `StateStore.MAX_NAMED_KEYS` (10), unique
or not. A named-key declaration only affects `define`; adding a key to
an existing store has no effect server-side.

## Binding a typed facade

The store carries raw bytes on the wire; `codecs` decide what your
application sees (`accounts.state_store(name, value_codec=codecs.json())`
or `accounts.state_store(name)` for raw/UTF-8 access).

**Simple primary keys only:** StateStore lookups (`get`, `put`, `delete`,
`iterate`) match on exact wire bytes, so primary keys must be a simple
scalar type (`str`, `bytes`, `int`, `bool`, or `uuid.UUID`) bound via a
simple-key codec (`codecs.utf8()`, `raw()`, `int64()`, `bool_()`,
`uuid_()`). Passing a class/dataclass, `dict`, or `codecs.json_of(...)`
as a StateStore key raises `TypeError` (class instances remain supported
on **Feed** keys).

### Schema codecs — protobuf and Avro

The Riverbed is bytes-only, so schema formats are a client-side
concern: pass `codecs.protobuf(...)` or `codecs.avro(...)` when binding
`accounts.state_store(name, value_codec=...)`.

## Writing & `StoreKeySet`

Define a typed `AbstractStoreKeySet` subclass once for your store's secondary keys so every `put` is strongly typed, or pass keyword arguments / inline builders / dicts:

```python
class PassportKeySet(AbstractStoreKeySet):
    def passport(self, v: str) -> "PassportKeySet":
        return self.put("passport", v)

    def department(self, v: str) -> "PassportKeySet":
        return self.put("department", v)

    @classmethod
    def with_(cls, passport: str, department: str) -> "PassportKeySet":
        return cls().passport(passport).department(department)

    @classmethod
    def with_passport(cls, passport: str) -> "PassportKeySet":
        return cls().passport(passport)

# Python keyword style:
store.put("emp-1", profile, PassportKeySet(passport="P123", department="eng"))

# Static factory / fluent chaining:
store.put("emp-1", profile, PassportKeySet.with_("P123", "eng"))
store.put("emp-1", profile, PassportKeySet.with_passport("P123").department("eng"))

# Lambda / builder block:
store.put("emp-1", profile, PassportKeySet.of(lambda k: k.passport("P123").department("eng")))

# Single default string fallback (maps to the store's first declared key):
store.put("emp-1", profile, profile.passport)

# Plain dict is still supported for dynamic keys:
store.put("user-1", profile,
          named={"passport": "P111", "department": "eng"})
store.put("user-2", profile2,
          named={"department": "eng"},
          mutation_id=uuid4(),
          metadata={"trace": b"t-1"})        # caller-owned idempotency + optional row Metadata
store.delete("user-1")
```

- `put(key, payload, named=...)` commits one journaled `put_row`
  through the store's RF3 quorum. `key`/`payload` accept `bytes` or
  `str` (UTF-8).
- `named` values are **typed**: `str` -> text, `int` -> i64,
  `bool` -> bool, `bytes` -> bytes, `None` -> null. A list value
  carries one typed value per posting component. You never hand-encode
  `getBytes()` for ordinary strings/numbers.
- Named values must match the store's declared keys — the server
  refuses undeclared names. `unique` claims arbitrate
  first-committed-wins by journal order.
- `mutation_id` is the idempotency identity: retry a timed-out put
  with the same id and it dedupes; reuse it with different contents
  and it conflicts.

## Reading

```python
row = store.get("user-1")                   # StoreRow | None
row.payload                                  # bytes
row.metadata                                 # dict[str, bytes] | None optional row Metadata
row.created_at_ns                            # int Unix epoch ns when first created
row.updated_at_ns                            # int Unix epoch ns of last mutation
row.update_count                             # int monotonic write count (1 on create)
row.freshness                                # applied_seq / committed_seq
                                             # / behind / served_by

rows = store.get_by("department", "eng")     # StoreRows — every match
rows.rows                                    # [StoreRow(key, payload, ...)]
rows.freshness.served_by                     # which Node answered
```

`get_by(named_key, value)` is the group/list lookup: one non-unique
named value resolves to **every** primary row carrying it. Pass
`strict=True` (with optional `wait_ms`) on `get`/`get_by` and the
serving replica bounded-waits for its applied journal to reach the
committed frontier rather than answering stale; non-strict reads still
report `freshness.behind` honestly.

## Iterating

```python
for row in store.iterate():                  # every row, primary-key order
    ...
page = store.page(limit=256)                 # one bounded page
page.next_key                                # continuation
page.pinned_seq                              # journal position the page
                                             # was pinned to
```

`iterate` pages `/v1/state-stores/iterate` — the same bounded,
ordered row set replica catch-up serves — so `pinned_seq` is the
iteration's freshness evidence.

## Lifecycle

```python
store.clear()                                # one journaled ClearAll
accounts.drop_state_store("employees")       # or store.drop()
```

- `clear` empties the store as one durable, idempotent mutation;
  replicas sweep rows and postings in bounded batches.
- `drop` tombstones the definition — the name cannot be recreated and
  every data path refuses. Rows already applied on replicas remain
  until a bounded reclaim pass.
- Feed-sourced stores: `accounts.define_state_store(spec, source=
  "events")` materializes committed Feed history; `sync`/
  `rebuild` are server-side operations, not SDK methods.

### Feed-sourced named keys

Named keys on a feed-sourced store declare a projection — how each
committed source record maps to typed lookup values. Every key carries
an `Extractor`:

```python
spec = (accounts.state_store("tagged")
        .add_unique_key("passport", extractor=Extractor.metadata("pp"))
        .add_non_unique_key("department", extractor=Extractor.json("dept")))
store = accounts.define_state_store(spec, source="events")
```

`Extractor.record_key()` reads the record's key,
`Extractor.metadata("pp")` a Metadata entry, `Extractor.json("dept")` a
dotted JSON-path over the payload. Missing fields and unparseable
payloads project a `Null` posting rather than stalling replay. Manual
stores omit `extractor` — `put` carries the values per row.

### WCL and typed commands

Everything above is a convenience over the Control Plane's two doors.
WCL spells `DEFINE`, `DROP`, `DESCRIBE`, and `SHOW` for stores (data ops
stay typed):

```python
client.wcl("DEFINE STATESTORE accounts.employees KEYS department, passport UNIQUE")
client.wcl("DEFINE STATESTORE accounts.tagged FROM FEED accounts.events KEYS passport = METADATA 'pp' UNIQUE, department = JSON 'dept'")
client.wcl("SHOW STATESTORES")
client.wcl("DESCRIBE STATESTORE accounts.employees")  # stage incl. "dropped"
client.wcl("DROP STATESTORE accounts.employees")
```

`commands` posts the typed command the facade builds for you:

```python
client.commands([
    {"command": "define_state_store", "name": "accounts.employees",
     "source": {"kind": "manual"},
     "named_keys": [{"name": "passport", "unique": True}]},
])
```

## What a StateStore facade is **not**

- **Not a local store** — there is no in-process copy to drift from
  the Nodes. Every read goes to a replica; freshness evidence tells
  you how current it was.
- **Not unique on non-unique keys** — `get_by` always returns a list.

## Errors

| Where | Type | Meaning / remedy |
|---|---|---|
| `add_unique_key`/`add_non_unique_key`/`add_key` #11 / duplicate / blank | `ValueError` | Declaration contract (10-key bound, distinct names). |
| `define` spec + `source` + bare named keys | `ValueError` | Feed-sourced keys need an `extractor` — checked before the call. |
| `define` manual spec + `extractor` | `ValueError` | Extractors apply to feed-sourced stores only. |
| Data op on unbound spec | `ValueError` | `StateStore.named` builds a spec; bind via `define_state_store` or `domain.state_store(name)`. |
| Undeclared named key / missing store | `Refused` (400) | Server-side contract — fix the declaration. |
| `mutation_id` reused differently | `Conflict` (409) | Retry with the original contents or a fresh id. |
| No quorum / replica down | `Unavailable` (503) | Retry — the journal needs a quorum to commit. |
| `strict` read can't catch up | `Conflict` (`index_behind`) | Bounded wait expired; retry or drop `strict`. |
