"""Order Service: sends ORDER_CREATED and ORDER_PAID events to shop.orders."""
from shopstream.config import DATA_DIR
from shopstream.producers.common import main

if __name__ == "__main__":
    main(DATA_DIR / "orders.jsonl", "order-service")
