from whitewater import WhitewaterClient


def main() -> None:
    client = WhitewaterClient(
        endpoints=["http://localhost:7371", "http://localhost:7372", "http://localhost:7373"],
        api_key="whitewater-local-development-admin-key",
    )
    client.wcl("""
        CREATE DOMAIN ops;
        CREATE FEED ops.audit;
        CREATE READER ops.audit.tail FROM ops.audit START AT BEGINNING;
    """)
    execution = client.commands([{"command": "show", "kind": "feeds"}])
    print("executed", len(execution.results), "commands at revision", execution.revision)


if __name__ == "__main__":
    main()
