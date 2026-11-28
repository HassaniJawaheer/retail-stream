from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from retail_stream.config import WAREHOUSE_ID


def validate_orders(orders: DataFrame, known_skus) -> DataFrame:
    """Valider les commandes v3 ; les contrats historiques v1/v2 sont désormais rejetés.

    entity_version et product_version doivent être positifs. Ce contrôle ne vérifie
    ni toutes les transitions précédentes, ni un historique des fiches produit.
    """

    def present(name):
        return F.length(F.trim(F.col(name))) > 0

    lifecycle = {
        "order_created": "created",
        "order_reserved": "reserved",
        "order_rejected": "rejected",
        "order_cancelled": "cancelled",
        "reservation_expired": "expired",
        "order_shipped": "shipped",
    }
    modern = F.col("version") == 3
    expected_status = F.create_map(*[F.lit(v) for pair in lifecycle.items() for v in pair])
    uuid_pattern = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
    items = F.col("payload.items")
    total = F.aggregate(
        items,
        F.lit(0).cast("decimal(38,0)"),
        lambda acc, item: (acc + item.quantity.cast("decimal(38,0)") * item.unit_price_cents).cast(
            "decimal(38,0)"
        ),
    )
    rules = {
        "INVALID_JSON_OR_TYPE": F.col("_corrupt_record").isNull() & F.col("raw_value").isNotNull(),
        "MISSING_EVENT_ID": present("event_id"),
        "UNSUPPORTED_EVENT_TYPE": F.col("event_type").isin(*lifecycle),
        "UNSUPPORTED_VERSION": modern,
        "INVALID_EVENT_TIME": F.col("event_time").isNotNull(),
        "MISSING_PRODUCER": present("producer"),
        "MISSING_ORDER_ID": present("payload.order_id"),
        "MISSING_CUSTOMER_ID": present("payload.customer_id"),
        "UNKNOWN_WAREHOUSE": F.when(
            F.col("event_type").isin("order_created", "order_rejected"),
            F.col("payload.warehouse_id").isNull(),
        ).otherwise(F.col("payload.warehouse_id") == WAREHOUSE_ID),
        "INVALID_LIFECYCLE": (
            (F.col("payload.status") == expected_status[F.col("event_type")])
            & (F.col("entity_version") > 0)
            & F.col("event_id").rlike(uuid_pattern)
            & F.col("payload.order_id").rlike(uuid_pattern)
            & F.when(F.col("event_type") == "order_rejected", present("payload.reason")).otherwise(
                F.lit(True)
            )
        ),
        "UNSUPPORTED_CURRENCY": F.col("payload.currency") == "EUR",
        "KEY_MISMATCH": F.col("kafka_key") == F.col("payload.order_id"),
        "EMPTY_ITEMS": F.size(items) > 0,
        "INVALID_ITEM": F.forall(
            items,
            lambda item: item.isNotNull()
            & (F.length(F.trim(item.sku)) > 0)
            & (item.quantity > 0)
            & (item.unit_price_cents >= 0),
        ),
        "INVALID_PRODUCT_VERSION": F.forall(
            items, lambda item: (item.product_version > 0) & (item.unit_price_cents > 0)
        ),
        "DUPLICATE_PRODUCT": (
            F.size(F.array_distinct(F.transform(items, lambda item: item.sku))) == F.size(items)
        ),
        "UNKNOWN_PRODUCT": F.forall(
            items,
            lambda item: item.sku.isin(*known_skus),
        ),
        "TOTAL_MISMATCH": (F.col("payload.total_amount_cents") >= 0)
        & (F.col("payload.total_amount_cents") == total),
    }
    errors = F.array(
        *[
            F.when(~F.coalesce(condition, F.lit(False)), F.lit(code))
            for code, condition in rules.items()
        ]
    )
    return orders.withColumn("errors", F.filter(errors, lambda error: error.isNotNull()))


def route_events(orders: DataFrame, valid_topic: str, invalid_topic: str) -> DataFrame:
    """validation_version=1 marque l'enveloppe de rejet, pas la révision exacte des règles."""
    valid = F.size("errors") == 0
    source = F.struct("topic", "partition", "offset", "kafka_timestamp")
    rejection = F.to_json(
        F.struct(
            "raw_value", "errors", source.alias("source"), F.lit(1).alias("validation_version")
        )
    )
    return orders.select(
        F.when(valid, F.lit(valid_topic)).otherwise(F.lit(invalid_topic)).alias("topic"),
        F.when(valid, F.col("kafka_key"))
        .otherwise(
            F.concat_ws(
                ":", "topic", F.col("partition").cast("string"), F.col("offset").cast("string")
            )
        )
        .alias("key"),
        F.when(valid, F.col("raw_value")).otherwise(rejection).alias("value"),
    )


def validate_inventory(frame, skus):
    """Contrat inventaire v1 : entity_version = stock_version pour les mouvements.

    Les réapprovisionnements portent la révision 1 à la demande et 2 à la réception.
    available décrit le stock non réservé, indépendamment du stock de sécurité.
    """
    p = F.col("payload")
    change = F.col("event_type") == "inventory_changed"
    uuid_pattern = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
    rules = {
        "INVALID_JSON": F.col("_corrupt_record").isNull() & F.col("raw_value").isNotNull(),
        "INVALID_EVENT_ID": F.col("event_id").rlike(uuid_pattern),
        "INVALID_TIME": F.col("event_time").isNotNull(),
        "INVALID_PRODUCER": F.length(F.trim(F.col("producer"))) > 0,
        "UNSUPPORTED_VERSION": F.col("version") == 1,
        "UNSUPPORTED_EVENT_TYPE": F.col("event_type").isin(
            "inventory_changed", "replenishment_requested", "replenishment_received"
        ),
        "UNKNOWN_PRODUCT": p.sku.isin(*skus),
        "UNKNOWN_WAREHOUSE": p.warehouse_id == WAREHOUSE_ID,
        "KEY_MISMATCH": F.col("kafka_key") == F.concat_ws(":", p.warehouse_id, p.sku),
        "INVALID_STOCK": ~change
        | (
            (p.physical >= 0)
            & (p.reserved >= 0)
            & (p.reserved <= p.physical)
            & (p.available == p.physical - p.reserved)
            & (p.stock_version > 0)
            & (F.col("entity_version") == p.stock_version)
            & p.physical_delta.isNotNull()
            & p.reserved_delta.isNotNull()
            & (F.length(p.operation_id) > 0)
            & p.reason.isin("initial", "reservation", "ship", "cancel", "expire", "receipt")
            & F.when(
                p.reason.isin("initial", "receipt"),
                (p.physical_delta >= 0) & (p.reserved_delta == 0),
            )
            .when(p.reason == "reservation", (p.physical_delta == 0) & (p.reserved_delta > 0))
            .when(
                p.reason == "ship", (p.physical_delta < 0) & (p.physical_delta == p.reserved_delta)
            )
            .otherwise((p.physical_delta == 0) & (p.reserved_delta < 0))
        ),
        "INVALID_REPLENISHMENT": change
        | (
            (p.quantity > 0)
            & p.replenishment_id.rlike(uuid_pattern)
            & (
                F.col("entity_version")
                == F.when(F.col("event_type") == "replenishment_requested", 1).otherwise(2)
            )
        ),
    }
    return frame.withColumn(
        "errors",
        F.filter(
            F.array(
                *[
                    F.when(~F.coalesce(condition, F.lit(False)), F.lit(code))
                    for code, condition in rules.items()
                ]
            ),
            lambda value: value.isNotNull(),
        ),
    )
