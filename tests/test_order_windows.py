import json
import os
import re
import signal
import subprocess
import sys
import time
from uuid import uuid4

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from retail_stream.aggregation import start_analytics, stop_queries
from retail_stream.catalog import connect
from retail_stream.cleanup import analytics_lock, candidates, purge_committed
from retail_stream.config import BOOTSTRAP_SERVERS
from retail_stream.streaming import create_spark
from retail_stream.window_storage import window_owner, write_windows

pytestmark = pytest.mark.integration


@pytest.fixture
def topic():
    name = f"retail.test.windows.{uuid4().hex}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    admin.create_topics([NewTopic(name, 1, 1)])[name].result(20)
    try:
        yield name
    finally:
        admin.delete_topics([name])[name].result(20)


def send(topic, *events):
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for identity, clock, amount in events:
        producer.produce(
            topic,
            key=identity,
            value=json.dumps(
                {
                    "event_id": identity,
                    "version": 3,
                    "event_type": "order_created",
                    "event_time": f"2026-11-28T{clock}+00:00",
                    "payload": {"order_id": identity, "total_amount_cents": amount},
                }
            ),
        )
    assert producer.flush(20) == 0


def totals(dsn):
    with connect(dsn) as conn:
        return {
            row["minute"]: (row["event_count"], int(row["amount_cents"]))
            for row in conn.execute(
                "SELECT to_char(window_start AT TIME ZONE 'UTC','HH24:MI') AS minute,"
                "event_count,amount_cents FROM order_window_metrics ORDER BY window_start"
            )
        }


def test_windows_duplicates_lateness_recovery_and_purge(
    operations_database, tmp_path, topic, monkeypatch
):
    spark = create_spark()
    queries = ()
    config = {"topic": topic, "watermark": "2 minutes"}
    try:
        with (
            analytics_lock(tmp_path) as root,
            window_owner(operations_database, root, config) as run_id,
        ):

            def run():
                nonlocal queries
                queries = start_analytics(
                    spark,
                    BOOTSTRAP_SERVERS,
                    topic,
                    operations_database,
                    root,
                    run_id,
                    available_now=True,
                )
                assert queries[1].awaitTermination(90)
                return queries[0].recentProgress

            send(topic, ("a", "12:00:10", 100), ("a", "12:00:10", 100), ("b", "12:00:20", 200))
            progress = run()
            assert totals(operations_database) == {"12:00": (2, 300)}
            assert any(
                p["stateOperators"][0]["customMetrics"]["numDroppedDuplicateRows"] == 1
                for p in progress
                if p["stateOperators"]
            )

            send(
                topic,
                ("c", "12:00:05", 300),
                ("a", "12:00:10", 100),
                ("boundary", "12:01:00", 50),
                ("d", "12:02:00", 400),
            )
            run()
            assert totals(operations_database) == {
                "12:00": (3, 600),
                "12:01": (1, 50),
                "12:02": (1, 400),
            }
            eligible = candidates(root, 0)
            assert eligible
            count, _ = purge_committed(root, 0)
            assert count == len(eligible)
            assert all(not p.exists() for p in eligible)
            assert list((root / "orders").glob("*.parquet"))
            before = totals(operations_database)
            run()
            assert totals(operations_database) == before

            send(topic, ("advance", "12:05:00", 500))
            progress = run()
            assert any(
                p["stateOperators"][0]["numRowsRemoved"] > 0
                for p in progress
                if p["stateOperators"]
            )
            send(topic, ("too-late", "12:00:30", 999), ("a", "12:00:10", 100))
            progress = run()
            assert totals(operations_database)["12:00"] == (3, 600)
            assert (
                sum(
                    p["stateOperators"][0]["numRowsDroppedByWatermark"]
                    for p in progress
                    if p["stateOperators"]
                )
                == 2
            )

            def fail_after_commit(batch, batch_id, dsn, identity):
                write_windows(batch, batch_id, dsn, identity)
                raise RuntimeError("failure after window commit")

            monkeypatch.setattr("retail_stream.aggregation.write_windows", fail_after_commit)
            send(topic, ("e", "12:05:20", 700))
            with pytest.raises(Exception, match="failure after window commit"):
                run()
            after = totals(operations_database)
            monkeypatch.setattr("retail_stream.aggregation.write_windows", write_windows)
            run()
            assert totals(operations_database) == after
            assert after["12:05"] == (2, 1200)
            with connect(operations_database) as conn:
                assert (
                    conn.execute("SELECT count(*) AS n FROM business_metrics").fetchone()["n"] == 0
                )
        with analytics_lock(root), window_owner(operations_database, root, config):
            pass
        with analytics_lock(root), pytest.raises(RuntimeError, match="Configuration"):
            with window_owner(operations_database, root, {"topic": "changed"}):
                pass
        (root / "metrics-checkpoint" / "metadata").unlink()
        with analytics_lock(root), pytest.raises(RuntimeError, match="Checkpoint"):
            with window_owner(operations_database, root, config):
                pass
    finally:
        stop_queries(queries)
        spark.stop()


def test_automatic_cleanup_and_sigterm(operations_database, tmp_path, topic):
    send(topic, ("first", "12:00:00", 100))
    log = tmp_path / "runner.log"
    env = dict(
        os.environ,
        DATABASE_URL=operations_database,
        KAFKA_VALID_TOPIC=topic,
        SPARK_ORDER_ANALYTICS_PATH=str(tmp_path / "state"),
    )
    with log.open("w") as output:
        process = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "from retail_stream.aggregation import main; main()",
                "--retention-hours",
                "0",
                "--cleanup-interval-seconds",
                "5",
            ],
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 100
            while time.monotonic() < deadline:
                assert process.poll() is None, log.read_text()
                if totals(operations_database).get("12:00") == (1, 100):
                    break
                time.sleep(1)
            else:
                pytest.fail(log.read_text())
            send(topic, ("second", "12:00:30", 200))
            deadline = time.monotonic() + 100
            while time.monotonic() < deadline:
                assert process.poll() is None, log.read_text()
                if totals(operations_database).get("12:00") == (2, 300) and re.search(
                    r"Purge Parquet : [1-9][0-9]* fichiers", log.read_text()
                ):
                    break
                time.sleep(1)
            else:
                pytest.fail(log.read_text())
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=40) == 0, log.read_text()
            assert totals(operations_database)["12:00"] == (2, 300)
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=40)
