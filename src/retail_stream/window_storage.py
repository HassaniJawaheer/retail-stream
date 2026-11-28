import json
from contextlib import contextmanager
from uuid import uuid4

from psycopg.types.json import Jsonb
from pyspark.sql import functions as F

from retail_stream.catalog import connect, migrate


@contextmanager
def window_owner(dsn, root, configuration):
    """Lier une génération de checkpoints à une seule destination PostgreSQL.

    run_id identifie le calcul, pas une version d'événement. Ne pas recréer
    les checkpoints pour remplir une table existante avec un historique partiel.
    """
    migrate(dsn)
    manifest = root / "run.json"
    with connect(dsn) as owner:
        if not owner.execute(
            "SELECT pg_try_advisory_lock(hashtext(current_schema()),7090) AS acquired"
        ).fetchone()["acquired"]:
            raise RuntimeError("Un calcul de fenêtres utilise déjà cette base.")
        existing = owner.execute("SELECT * FROM order_analytics_run").fetchone()
        if not existing and any(
            (root / name / "metadata").exists()
            for name in ("dedup-checkpoint", "metrics-checkpoint")
        ):
            raise RuntimeError("Base analytique absente : restauration cohérente requise.")
        if manifest.exists():
            run_id = json.loads(manifest.read_text())["run_id"]
        elif existing:
            raise RuntimeError("Identité des checkpoints absente : restauration cohérente requise.")
        else:
            run_id = str(uuid4())
            with manifest.open("x") as handle:
                json.dump({"run_id": run_id}, handle)
        if existing and (
            str(existing["run_id"]) != run_id or existing["configuration"] != configuration
        ):
            raise RuntimeError(
                "Configuration différente : utiliser une nouvelle destination de calcul."
            )
        if existing and existing["last_batch"] >= 0:
            for name in ("dedup-checkpoint", "metrics-checkpoint"):
                if not (root / name / "metadata").exists():
                    raise RuntimeError("Checkpoint manquant : restauration cohérente requise.")
        owner.execute(
            "INSERT INTO order_analytics_run (run_id,configuration) VALUES (%s,%s) "
            "ON CONFLICT DO NOTHING",
            (run_id, Jsonb(configuration)),
        )
        owner.commit()
        yield run_id


def write_windows(batch, batch_id, dsn, run_id):
    """Remplacer les totaux Spark et confirmer le lot dans la même transaction.

    batch_id croît dans cette génération de checkpoint. Un rejeu après commit
    PostgreSQL est ignoré ; il ne réadditionne jamais un résultat déjà cumulé.
    """
    with connect(dsn) as conn:
        conn.execute("SET LOCAL TIME ZONE 'UTC'")
        state = conn.execute("SELECT * FROM order_analytics_run FOR UPDATE").fetchone()
        if not state or str(state["run_id"]) != run_id:
            raise RuntimeError("Génération analytique inconnue.")
        if batch_id <= state["last_batch"]:
            return
        # Les datetime Python collectés dépendent du fuseau de la machine ; utiliser epoch.
        rows = batch.select(
            F.col("window_start").cast("long").alias("start_epoch"),
            F.col("window_end").cast("long").alias("end_epoch"),
            "event_type",
            "reason",
            "event_count",
            "amount_cents",
        )
        for row in rows.toLocalIterator():
            conn.execute(
                """INSERT INTO order_window_metrics
                VALUES (to_timestamp(%s),to_timestamp(%s),%s,%s,%s,%s)
                ON CONFLICT (window_start,event_type,reason) DO UPDATE SET
                window_end=EXCLUDED.window_end,event_count=EXCLUDED.event_count,
                amount_cents=EXCLUDED.amount_cents""",
                (
                    row.start_epoch,
                    row.end_epoch,
                    row.event_type,
                    row.reason,
                    row.event_count,
                    row.amount_cents,
                ),
            )
        conn.execute("UPDATE order_analytics_run SET last_batch=%s", (batch_id,))
