import argparse
import math
import signal
import time
from pathlib import Path
from threading import Event

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from retail_stream.cleanup import analytics_lock, purge_committed
from retail_stream.config import (
    BOOTSTRAP_SERVERS,
    DATABASE_URL,
    ORDER_ANALYTICS_PATH,
    ORDER_WATERMARK,
    VALID_TOPIC,
)
from retail_stream.inventory import ORDER_STATES
from retail_stream.streaming import create_spark, read_orders
from retail_stream.window_storage import window_owner, write_windows

FACT_SCHEMA = StructType(
    [
        StructField("event_time", TimestampType()),
        StructField("event_type", StringType()),
        StructField("reason", StringType()),
        StructField("amount_cents", LongType()),
    ]
)


def order_facts(orders, watermark):
    """La déduplication mémorise les event_id ; le watermark borne cet état."""
    return (
        orders.filter((F.col("version") == 3) & F.col("event_type").isin(*ORDER_STATES))
        .withWatermark("event_time", watermark)
        .dropDuplicatesWithinWatermark(["event_id"])
        .select(
            "event_time",
            "event_type",
            F.coalesce("payload.reason", F.lit("")).alias("reason"),
            F.col("payload.total_amount_cents").alias("amount_cents"),
        )
    )


def aggregate_orders(facts, watermark):
    """Cumuler dans Spark les fenêtres UTC [début, fin), nettoyées au watermark."""
    return (
        facts.withWatermark("event_time", watermark)
        .groupBy(F.window("event_time", "1 minute"), "event_type", "reason")
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("amount_cents").cast("decimal(38,0)")).alias("amount_cents"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "event_type",
            "reason",
            "event_count",
            "amount_cents",
        )
    )


def start_analytics(
    spark, bootstrap_servers, topic, dsn, root, run_id, watermark="2 minutes", available_now=False
):
    root = Path(root).resolve()
    staging = root / "orders"
    staging.mkdir(parents=True, exist_ok=True)
    writer = (
        order_facts(read_orders(spark, bootstrap_servers, topic), watermark)
        .writeStream.format("parquet")
        .option("path", str(staging))
        .option("checkpointLocation", str(root / "dedup-checkpoint"))
        .queryName("order-window-dedup")
        .outputMode("append")
    )
    facts = spark.readStream.schema(FACT_SCHEMA).parquet(str(staging))
    metrics = (
        aggregate_orders(facts, watermark)
        .writeStream.foreachBatch(
            lambda batch, batch_id: write_windows(batch, batch_id, dsn, run_id)
        )
        .option("checkpointLocation", str(root / "metrics-checkpoint"))
        .queryName("order-windows")
        .outputMode("update")
    )
    dedup = None
    try:
        if available_now:
            dedup = writer.trigger(availableNow=True).start()
            dedup.awaitTermination()
            result = metrics.trigger(availableNow=True).start()
        else:
            dedup = writer.trigger(processingTime="5 seconds").start()
            result = metrics.trigger(processingTime="5 seconds").start()
        return dedup, result
    except BaseException:
        if dedup is not None and dedup.isActive:
            dedup.stop()
        raise


def stop_queries(queries):
    for query in reversed(queries):
        if query.isActive:
            query.stop()


def report_progress(query, seen):
    progress = query.lastProgress
    if not progress or seen.get(query.name) == progress["batchId"]:
        return
    seen[query.name] = progress["batchId"]
    states = progress.get("stateOperators", [])
    late = sum(s.get("numRowsDroppedByWatermark", 0) for s in states)
    duplicates = sum(s.get("customMetrics", {}).get("numDroppedDuplicateRows", 0) for s in states)
    print(
        f"{query.name} lot={progress['batchId']} lus={progress['numInputRows']} "
        f"doublons={duplicates} trop_anciens={late} "
        f"watermark={progress.get('eventTime', {}).get('watermark')}",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description="Fenêtres Spark de commandes et purge Parquet.")
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--retention-hours", type=float, default=24)
    parser.add_argument("--cleanup-interval-seconds", type=float, default=300)
    args = parser.parse_args()
    if (
        not math.isfinite(args.retention_hours)
        or args.retention_hours < 0
        or not math.isfinite(args.cleanup_interval_seconds)
        or args.cleanup_interval_seconds <= 0
    ):
        parser.error("Rétention positive ou nulle et intervalle strictement positif requis.")
    stopping = Event()
    previous = {
        sig: signal.signal(sig, lambda signum, frame: stopping.set())
        for sig in (signal.SIGINT, signal.SIGTERM)
    }
    spark = None
    queries = ()
    try:
        with analytics_lock(ORDER_ANALYTICS_PATH) as root:
            config = {
                "path": str(root),
                "bootstrap_servers": BOOTSTRAP_SERVERS,
                "topic": VALID_TOPIC,
                "watermark": ORDER_WATERMARK,
                "window": "1 minute",
            }
            with window_owner(DATABASE_URL, root, config) as run_id:
                spark = create_spark()

                def start():
                    return start_analytics(
                        spark,
                        BOOTSTRAP_SERVERS,
                        VALID_TOPIC,
                        DATABASE_URL,
                        root,
                        run_id,
                        ORDER_WATERMARK,
                        args.available_now,
                    )

                try:
                    queries = start()
                    last_cleanup = time.monotonic()
                    seen = {}
                    while not stopping.is_set():
                        for query in queries:
                            query.awaitTermination(0.5)
                            report_progress(query, seen)
                        finished = not any(q.isActive for q in queries)
                        if (
                            finished
                            or time.monotonic() - last_cleanup >= args.cleanup_interval_seconds
                        ):
                            # Suspendre les requêtes avant de lire les journaux Spark et supprimer.
                            stop_queries(queries)
                            try:
                                count, size = purge_committed(root, args.retention_hours)
                                print(
                                    f"Purge Parquet : {count} fichiers, {size} octets.", flush=True
                                )
                            except (OSError, ValueError, KeyError, TypeError) as error:
                                print(f"Purge refusée : {error}", flush=True)
                            if finished or stopping.is_set():
                                break
                            queries = start()
                            last_cleanup = time.monotonic()
                finally:
                    stop_queries(queries)
    finally:
        try:
            stop_queries(queries)
        finally:
            if spark is not None:
                spark.stop()
            for sig, handler in previous.items():
                signal.signal(sig, handler)
