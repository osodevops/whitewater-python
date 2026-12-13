from whitewater import AbstractStoreKeySet, StateStore, WhitewaterClient, codecs


class PassportKeySet(AbstractStoreKeySet):
    def passport(self, v: str) -> "PassportKeySet":
        return self.put("passport", v)

    def department(self, v: str) -> "PassportKeySet":
        return self.put("department", v)

    @classmethod
    def with_(cls, passport: str, department: str) -> "PassportKeySet":
        return cls().passport(passport).department(department)


def main() -> None:
    client = WhitewaterClient(
        endpoints=["http://localhost:7371"],
        api_key="whitewater-local-development-admin-key",
    )
    accounts = client.create_domain("accounts")
    spec = (
        StateStore.named("employees")
        .add_unique_key("passport")
        .add_non_unique_key("department")
    )
    accounts.define_state_store(spec)

    store = accounts.state_store("employees", value_codec=codecs.json())
    store.put(
        "emp-1",
        {"name": "alice", "department": "eng", "passport": "P111"},
        PassportKeySet.with_("P111", "eng"),
        metadata={"trace": b"t-1"},
    )
    row = store.get("emp-1", strict=True, wait_ms=5000)
    assert row is not None
    print(row.payload, "created=", row.created_at_ns, "updates=", row.update_count)
    store.clear()
    store.drop()


if __name__ == "__main__":
    main()
