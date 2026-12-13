from whitewater import WhitewaterClient, codecs


def main() -> None:
    client = WhitewaterClient(
        endpoints=["http://localhost:7371", "http://localhost:7372", "http://localhost:7373"],
        api_key="whitewater-local-development-admin-key",
    )
    shop = client.create_domain("shop")
    shop.create_feed("orders")

    orders = shop.feed("orders", value_codec=codecs.json())
    with orders.writer("ingest") as writer:
        ack = writer.append("order-1", {"id": "order-1", "total": 42})
        print("committed", ack.message_id)


if __name__ == "__main__":
    main()
