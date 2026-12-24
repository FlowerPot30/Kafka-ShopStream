"""Settings shared by every ShopStream program."""
import os
from pathlib import Path

# Repository root and the folder with the input files.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

# The 3 brokers from the course, as seen from your own computer.
# You can override this with an environment variable if your ports are different.
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095")

ORDERS_TOPIC = "shop.orders"
DLQ_TOPIC = "shop.orders.dlq"

# Result files (SQLite databases). They are created in the folder where you run the programs
# (run every command from the repository root).
ORDERS_DB = "orders.db"
SALES_DB = "sales.db"

# The four delivery zones. The position in this list is the partition number.
ZONES = ("NORTH", "SOUTH", "EAST", "WEST")

