"""Fulfilment Service: sends ORDER_SHIPPED, ORDER_DELIVERED and ORDER_CANCELLED events to shop.orders."""
from shopstream.config import DATA_DIR
from shopstream.producers.common import main

if __name__ == "__main__":
    main(DATA_DIR / "fulfilment.jsonl", "fulfilment-service")
