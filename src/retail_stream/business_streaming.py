import argparse
import json
import signal
from threading import Event

from psycopg.types.json import Jsonb
from pyspark.sql import functions as F

from retail_stream.catalog import connect, migrate
from retail_stream.config import (
    BOOTSTRAP_SERVERS,
    BUSINESS_CHECKPOINT,
    DATABASE_URL,
    INVENTORY_VALID_TOPIC,
    VALID_TOPIC,
)
from retail_stream.inventory import ORDER_STATES
from retail_stream.streaming import create_spark, read_orders


def write_business_batch(batch, batch_id, dsn=DATABASE_URL):
    """Appliquer chaque event_id une fois, avec projections et métriques dans la même transaction.

    order_projection.entity_version et inventory_projection.stock_version n'avancent
    que vers une révision supérieure. Ce contrôle n'assure pas la réception de toutes
    les versions intermédiaires. Un ancien événement inédit contribue aux métriques
    selon event_time sans faire régresser l'état courant. Un même event_id contradictoire
    est refusé ; les conflits de version entre identifiants différents ne sont pas détectés.
    batch_id est un numéro de lot Spark, pas la clé de déduplication persistante.
    """
    with connect(dsn) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(current_schema()),7086)")
        inserted = []
        for row in batch.select("event_id", "raw_value").toLocalIterator():
            event = json.loads(row.raw_value)
            fresh = conn.execute(
                "INSERT INTO analytics_events (event_id,event) VALUES (%s,%s) "
                "ON CONFLICT DO NOTHING RETURNING event_id",
                (row.event_id, Jsonb(event)),
            ).fetchone()
            if not fresh:
                previous = conn.execute(
                    "SELECT event FROM analytics_events WHERE event_id=%s", (row.event_id,)
                ).fetchone()["event"]
                if previous != event:
                    raise ValueError(f"Identifiant événement contradictoire : {row.event_id}")
                continue
            inserted.append(row.event_id)
            p = event["payload"]
            kind = event["event_type"]
            if kind == "inventory_changed":
                conn.execute(
                    """INSERT INTO inventory_projection VALUES (%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (warehouse_id,sku) DO UPDATE SET physical=EXCLUDED.physical,
                    reserved=EXCLUDED.reserved,available=EXCLUDED.available,
                    stock_version=EXCLUDED.stock_version,event_time=EXCLUDED.event_time
                    WHERE inventory_projection.stock_version<EXCLUDED.stock_version""",
                    (
                        p["warehouse_id"],
                        p["sku"],
                        p["physical"],
                        p["reserved"],
                        p["available"],
                        p["stock_version"],
                        event["event_time"],
                    ),
                )
            elif kind in ORDER_STATES:
                conn.execute(
                    """INSERT INTO order_projection VALUES (%s,%s,%s,%s,%s)
                    ON CONFLICT (order_id) DO UPDATE SET
                    status=EXCLUDED.status,reason=EXCLUDED.reason,
                    entity_version=EXCLUDED.entity_version,event_time=EXCLUDED.event_time
                    WHERE order_projection.entity_version<EXCLUDED.entity_version""",
                    (
                        p["order_id"],
                        p["status"],
                        p.get("reason"),
                        event["entity_version"],
                        event["event_time"],
                    ),
                )
            elif kind.startswith("replenishment_"):
                conn.execute(
                    """INSERT INTO replenishment_projection VALUES (%s,%s,%s,%s,%s)
                    ON CONFLICT (replenishment_id) DO UPDATE SET
                    requested_at=COALESCE(replenishment_projection.requested_at,EXCLUDED.requested_at),
                    received_at=COALESCE(replenishment_projection.received_at,EXCLUDED.received_at)""",
                    (
                        p["replenishment_id"],
                        p["sku"],
                        p["quantity"],
                        event["event_time"] if kind.endswith("requested") else None,
                        event["event_time"] if kind.endswith("received") else None,
                    ),
                )
        if not inserted:
            return
        fresh = batch.filter(F.col("event_id").isin(*inserted)).dropDuplicates(["event_id"])
        orders = fresh.filter(F.col("event_type").isin(*ORDER_STATES))
        metrics = orders.groupBy(
            F.window("event_time", "1 minute").alias("minute"),
            "event_type",
            F.coalesce("payload.reason", F.lit("")).alias("reason"),
        ).agg(
            F.count("*").alias("n"),
            F.sum(F.col("payload.total_amount_cents").cast("decimal(38,0)")).alias("amount"),
        )
        for row in metrics.select(
            F.col("minute.start").cast("long").alias("epoch"), "event_type", "reason", "n", "amount"
        ).toLocalIterator():
            conn.execute(
                """INSERT INTO business_metrics VALUES (to_timestamp(%s),%s,%s,%s,%s)
                ON CONFLICT (window_start,event_type,reason) DO UPDATE SET
                event_count=business_metrics.event_count+EXCLUDED.event_count,
                amount_cents=business_metrics.amount_cents+EXCLUDED.amount_cents""",
                (row.epoch, row.event_type, row.reason, row.n, row.amount),
            )
        movements = (
            fresh.filter(F.col("event_type") == "inventory_changed")
            .groupBy(
                F.window("event_time", "1 minute").alias("minute"), "payload.sku", "payload.reason"
            )
            .agg(
                F.count("*").alias("n"),
                F.sum("payload.physical_delta").alias("physical"),
                F.sum("payload.reserved_delta").alias("reserved"),
            )
        )
        for row in movements.select(
            F.col("minute.start").cast("long").alias("epoch"),
            "sku",
            "reason",
            "n",
            "physical",
            "reserved",
        ).toLocalIterator():
            conn.execute(
                """INSERT INTO movement_metrics VALUES (to_timestamp(%s),%s,%s,%s,%s,%s)
                ON CONFLICT (window_start,sku,reason) DO UPDATE SET
                movement_count=movement_metrics.movement_count+EXCLUDED.movement_count,
                physical_delta=movement_metrics.physical_delta+EXCLUDED.physical_delta,
                reserved_delta=movement_metrics.reserved_delta+EXCLUDED.reserved_delta""",
                (row.epoch, row.sku, row.reason, row.n, row.physical, row.reserved),
            )


def start_business(
    spark,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    dsn=DATABASE_URL,
    checkpoint=BUSINESS_CHECKPOINT,
    orders_topic=VALID_TOPIC,
    inventory_topic=INVENTORY_VALID_TOPIC,
    available_now=False,
):
    if orders_topic == inventory_topic:
        raise ValueError("Les topics source doivent être distincts")
    migrate(dsn)
    source = read_orders(spark, bootstrap_servers, f"{orders_topic},{inventory_topic}")

    def process(batch, batch_id):
        # Les commandes historiques déjà présentes dans orders.valid sont ignorées.
        accepted = batch.filter(
            (F.col("topic") == inventory_topic)
            | ((F.col("topic") == orders_topic) & (F.col("version") == 3))
        )
        accepted.persist()
        try:
            write_business_batch(accepted, batch_id, dsn)
        finally:
            accepted.unpersist()

    writer = source.writeStream.foreachBatch(process).option("checkpointLocation", checkpoint)
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="5 seconds")
    return writer.queryName("retail-business").start()


def main():
    parser = argparse.ArgumentParser(description="Analyser les commandes et les stocks métier.")
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    spark = create_spark()
    query = None
    stopping = Event()
    previous = {
        sig: signal.signal(sig, lambda signum, frame: stopping.set())
        for sig in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        query = start_business(spark, available_now=args.available_now)
        print("Analyse métier active : commandes et stocks → PostgreSQL", flush=True)
        while not stopping.is_set():
            if query.awaitTermination(1):
                break
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()
        for sig, handler in previous.items():
            signal.signal(sig, handler)
