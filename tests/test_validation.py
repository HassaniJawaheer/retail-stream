import copy
import json
from datetime import datetime

import pytest

from retail_stream.catalog import connect
from retail_stream.inventory import place_order
from retail_stream.streaming import create_spark, parse_orders
from retail_stream.validation import validate_inventory, validate_orders


@pytest.mark.integration
def test_category_contracts(operations_database):
    place_order("validation", "c", [("SKU-001", 2)], operations_database)
    with connect(operations_database) as conn:
        order = conn.execute(
            "SELECT event FROM outbox WHERE event->>'event_type'='order_reserved' LIMIT 1"
        ).fetchone()["event"]
        stock = conn.execute(
            "SELECT event FROM outbox WHERE event->>'event_type'='inventory_changed' LIMIT 1"
        ).fetchone()["event"]
    spark = create_spark()

    def validate(event, validator, key):
        frame = spark.createDataFrame(
            [(key, json.dumps(event), "source", 0, 0, datetime(2026, 1, 1))],
            "key string,value string,topic string,partition int,offset long,timestamp timestamp",
        )
        return (
            validator(
                parse_orders(frame),
                ["SKU-001"] if validator == validate_orders else [stock["payload"]["sku"]],
            )
            .first()
            .errors
        )

    try:
        key = order["payload"]["order_id"]
        assert validate(order, validate_orders, key) == []
        for field, value, code in [
            ("quantity", -1, "INVALID_ITEM"),
            ("sku", "UNKNOWN", "UNKNOWN_PRODUCT"),
            ("product_version", 0, "INVALID_PRODUCT_VERSION"),
        ]:
            bad = copy.deepcopy(order)
            bad["payload"]["items"][0][field] = value
            assert code in validate(bad, validate_orders, key)
        bad = copy.deepcopy(order)
        bad["payload"]["total_amount_cents"] += 1
        assert "TOTAL_MISMATCH" in validate(bad, validate_orders, key)
        bad = copy.deepcopy(order)
        bad["payload"]["status"] = "shipped"
        assert "INVALID_LIFECYCLE" in validate(bad, validate_orders, key)
        stock_key = f"{stock['payload']['warehouse_id']}:{stock['payload']['sku']}"
        assert validate(stock, validate_inventory, stock_key) == []
        for field, value in [("available", -1), ("reserved", 100), ("stock_version", 0)]:
            bad = copy.deepcopy(stock)
            bad["payload"][field] = value
            assert "INVALID_STOCK" in validate(bad, validate_inventory, stock_key)
        assert "KEY_MISMATCH" in validate(stock, validate_inventory, "wrong")
    finally:
        spark.stop()
