import os

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
ORDERS_TOPIC = os.getenv("KAFKA_ORDERS_TOPIC", "retail.orders.raw")

VALID_TOPIC = os.getenv("KAFKA_VALID_TOPIC", "retail.orders.valid")
INVALID_TOPIC = os.getenv("KAFKA_INVALID_TOPIC", "retail.orders.invalid")


DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://retail:retail_local@127.0.0.1:5433/retail")

WAREHOUSE_ID = "WH-CORBEIL-01"

INVENTORY_TOPIC = os.getenv("KAFKA_INVENTORY_TOPIC", "retail.inventory.events")
INVENTORY_INVALID_TOPIC = os.getenv("KAFKA_INVENTORY_INVALID_TOPIC", "retail.inventory.invalid")
# Les suffixes des dossiers identifient des générations de traitements, pas les contrats JSON.
# Ils n'effectuent aucune migration automatique des événements ou des checkpoints.
BUSINESS_CHECKPOINT = os.getenv("SPARK_BUSINESS_CHECKPOINT", ".state/checkpoints/business-v2")
BUSINESS_VALIDATION_CHECKPOINT = os.getenv(
    "SPARK_BUSINESS_VALIDATION_CHECKPOINT",
    ".state/checkpoints/events-validation-v1",
)

INVENTORY_VALID_TOPIC = os.getenv("KAFKA_INVENTORY_VALID_TOPIC", "retail.inventory.valid")

ORDER_ANALYTICS_PATH = os.getenv("SPARK_ORDER_ANALYTICS_PATH", ".state/order-analytics-v1")
ORDER_WATERMARK = os.getenv("SPARK_ORDER_WATERMARK", "2 minutes")
