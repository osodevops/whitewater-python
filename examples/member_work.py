from whitewater import ReaderStart, WhitewaterClient


def main() -> None:
    client = WhitewaterClient(
        endpoints=["http://localhost:7371", "http://localhost:7372", "http://localhost:7373"],
        api_key="whitewater-local-development-admin-key",
    )
    demo = client.create_domain("demo")
    demo.create_feed("work")
    demo.create_subscription("audit", "work", ReaderStart.beginning())

    member = demo.member_client("audit")
    joined = member.join()
    print("joined subscription epoch", joined.ownership_epoch)


if __name__ == "__main__":
    main()
