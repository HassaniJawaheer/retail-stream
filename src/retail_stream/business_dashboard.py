from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import psycopg
import streamlit as st

from retail_stream.catalog import connect
from retail_stream.config import DATABASE_URL


def load_business(dsn=DATABASE_URL):
    with connect(dsn) as conn:
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute("SET LOCAL statement_timeout='5s'")
        stocks = conn.execute("""SELECT p.sku,p.name,p.status,s.physical,s.reserved,s.available,
            s.stock_version,s.event_time,
            i.version AS operational_version,
            i.physical AS current_physical,i.reserved AS current_reserved,
            CASE WHEN s.stock_version IS NULL OR s.stock_version<>i.version
                OR s.physical<>i.physical OR s.reserved<>i.reserved THEN true ELSE false END AS lag,
            i.reorder_point,i.safety_stock,
            i.physical-i.reserved AS operational_unreserved,
            GREATEST(i.physical-i.reserved-i.safety_stock,0) AS operational_reservable
            FROM products p JOIN inventory i USING(sku)
            LEFT JOIN inventory_projection s ON s.sku=i.sku AND s.warehouse_id=i.warehouse_id
            ORDER BY p.sku""").fetchall()
        metrics = conn.execute(
            "SELECT * FROM order_window_metrics ORDER BY window_start"
        ).fetchall()
        replenishments = conn.execute("""SELECT *,
            EXTRACT(EPOCH FROM received_at-requested_at) AS delay_seconds
            FROM replenishment_projection ORDER BY requested_at DESC NULLS LAST""").fetchall()
        movements = conn.execute(
            "SELECT * FROM movement_metrics ORDER BY window_start DESC LIMIT 100"
        ).fetchall()
        pending = conn.execute(
            "SELECT count(*) AS n FROM outbox WHERE published_at IS NULL"
        ).fetchone()["n"]
    return stocks, metrics, replenishments, movements, pending


ORDER_LABELS = {
    "order_created": "Demandes",
    "order_reserved": "Réservations réussies",
    "order_rejected": "Refus",
    "order_shipped": "Expéditions",
    "order_cancelled": "Annulations",
    "reservation_expired": "Expirations",
}
REASONS = {
    "INSUFFICIENT_STOCK": "Stock insuffisant",
    "PRODUCT_NOT_SELLABLE": "Produit indisponible à la vente",
}
STATUS = {"active": "Actif", "inactive": "Inactif", "discontinued": "Arrêté"}
MOVEMENTS = {
    "reservation": "Réservation",
    "ship": "Expédition",
    "cancel": "Annulation",
    "expire": "Expiration",
    "receipt": "Réapprovisionnement",
    "initial": "Stock initial",
}


def refusal_summary(metrics):
    frame = pd.DataFrame(metrics)
    if frame.empty:
        return pd.DataFrame(columns=["Motif", "Refus"])
    rejected = frame.loc[frame["event_type"] == "order_rejected"].copy()
    rejected["Motif"] = rejected["reason"].map(REASONS).fillna("Autre motif")
    return (
        rejected.groupby("Motif", as_index=False)["event_count"]
        .sum()
        .rename(columns={"event_count": "Refus"})
        .sort_values("Refus", ascending=False)
    )


def filter_stock(frame, search, status, availability):
    selected = frame.copy()
    if search.strip():
        selected = selected[
            selected["sku"].str.contains(search.strip(), case=False, regex=False)
            | selected["name"].str.contains(search.strip(), case=False, regex=False)
        ]
    if status != "Tous":
        selected = selected[selected["status"].map(STATUS) == status]
    if availability == "Disponibles":
        selected = selected[
            (selected["status"] == "active") & (selected["operational_reservable"] > 0)
        ]
    elif availability == "Indisponibles":
        selected = selected[
            (selected["status"] != "active") | (selected["operational_reservable"] == 0)
        ]
    return selected


def render_business():
    try:
        stocks, metrics, replenishments, movements, pending = load_business()
    except psycopg.errors.UndefinedTable:
        st.info("Le catalogue n’est pas encore initialisé.")
        return
    except psycopg.Error:
        st.error("Les données sont momentanément indisponibles.")
        return
    now = datetime.now(ZoneInfo("Europe/Paris"))
    st.caption(
        f"Corbeil-Essonnes · Dernière actualisation : {now:%d/%m/%Y %H:%M:%S} (heure de Paris)"
    )
    totals = {}
    for row in metrics:
        totals[row["event_type"]] = totals.get(row["event_type"], 0) + row["event_count"]
    overview, stock_tab, orders_tab, supply_tab, movement_tab = st.tabs(
        ["Vue d’ensemble", "Stocks", "Commandes", "Réapprovisionnements", "Mouvements"]
    )
    frame = pd.DataFrame(stocks)
    with overview:
        cards = st.columns(5)
        cards[0].metric("Produits actifs", sum(row["status"] == "active" for row in stocks))
        for card, kind in zip(cards[1:], list(ORDER_LABELS)[:4], strict=True):
            card.metric(ORDER_LABELS[kind], totals.get(kind, 0))
        st.caption(
            "Activité cumulée depuis le début du suivi. Les étapes d’une commande "
            "ne s’additionnent pas. Les opérations reçues très tard peuvent manquer."
        )
        if pending or any(row["lag"] for row in stocks):
            st.info(
                "Certaines opérations récentes ne sont pas encore reflétées dans les indicateurs."
            )
        if stocks:
            blocked = sum(
                row["status"] == "active" and row["operational_reservable"] == 0 for row in stocks
            )
            if blocked:
                st.warning(f"{blocked} produits actifs sans quantité disponible à la vente.")
        st.subheader("Refus par motif")
        refusals = refusal_summary(metrics)
        decisions = totals.get("order_reserved", 0) + totals.get("order_rejected", 0)
        if decisions:
            st.caption(
                f"Taux de refus parmi les décisions reçues : "
                f"{100 * totals.get('order_rejected', 0) / decisions:.1f} %"
            )
        if refusals.empty:
            st.info("Aucun refus enregistré.")
        else:
            st.bar_chart(refusals, x="Motif", y="Refus", horizontal=True)
            with st.expander("Voir le tableau des refus"):
                st.dataframe(refusals, hide_index=True, width="stretch")
    with stock_tab:
        if frame.empty:
            st.info("Aucun produit initialisé.")
        else:
            search = st.text_input("Rechercher un produit ou une référence", key="stock_search")
            left, right = st.columns(2)
            status = left.selectbox("Statut", ["Tous", *STATUS.values()], key="stock_status")
            availability = right.selectbox(
                "Disponibilité",
                ["Toutes", "Disponibles", "Indisponibles"],
                key="stock_availability",
            )
            selected = filter_stock(frame, search, status, availability)
            display = selected[
                [
                    "sku",
                    "name",
                    "status",
                    "current_physical",
                    "current_reserved",
                    "safety_stock",
                    "operational_reservable",
                ]
            ].copy()
            display["status"] = display["status"].map(STATUS)
            display = display.rename(
                columns={
                    "sku": "Référence",
                    "name": "Produit",
                    "status": "Statut",
                    "current_physical": "En entrepôt",
                    "current_reserved": "Réservé",
                    "safety_stock": "Stock de sécurité",
                    "operational_reservable": "Quantité réservable",
                }
            )
            st.caption(
                f"{len(display)} produits affichés · Quantités actuelles. "
                "Les produits inactifs ou arrêtés ne sont pas en vente."
            )
            st.dataframe(display, hide_index=True, width="stretch")
    with orders_tab:
        st.subheader("Activité des commandes par minute")
        if not metrics:
            st.info("Aucune activité enregistrée.")
        else:
            chart = (
                pd.DataFrame(metrics)
                .pivot_table(
                    index="window_start",
                    columns="event_type",
                    values="event_count",
                    aggfunc="sum",
                    fill_value=0,
                )
                .rename(columns=ORDER_LABELS)
            )
            chart.index = pd.to_datetime(chart.index, utc=True).tz_convert("Europe/Paris")
            st.bar_chart(chart)
    with supply_tab:
        if not replenishments:
            st.info("Aucun réapprovisionnement enregistré.")
        else:
            supply = pd.DataFrame(replenishments)
            supply["Statut"] = (
                supply["received_at"].notna().map({True: "Reçu", False: "En attente"})
            )
            st.bar_chart(supply.groupby("Statut").size().rename("Réapprovisionnements"))
            for field in ("requested_at", "received_at"):
                supply[field] = pd.to_datetime(supply[field], utc=True).dt.tz_convert(
                    "Europe/Paris"
                )
            st.dataframe(
                supply[["sku", "quantity", "Statut", "requested_at", "received_at"]].rename(
                    columns={
                        "sku": "Référence",
                        "quantity": "Quantité",
                        "requested_at": "Demandé le",
                        "received_at": "Reçu le",
                    }
                ),
                hide_index=True,
                width="stretch",
            )
    with movement_tab:
        st.caption("Les 100 dernières lignes de mouvements par minute et produit.")
        if not movements:
            st.info("Aucun mouvement enregistré.")
        else:
            movement = pd.DataFrame(movements)
            movement["reason"] = movement["reason"].map(MOVEMENTS).fillna("Autre mouvement")
            movement["window_start"] = pd.to_datetime(
                movement["window_start"], utc=True
            ).dt.tz_convert("Europe/Paris")
            st.bar_chart(
                movement.pivot_table(
                    index="window_start",
                    columns="reason",
                    values="movement_count",
                    aggfunc="sum",
                    fill_value=0,
                )
            )
            st.dataframe(
                movement.rename(
                    columns={
                        "window_start": "Minute",
                        "sku": "Référence",
                        "reason": "Motif",
                        "movement_count": "Mouvements",
                        "physical_delta": "Variation physique",
                        "reserved_delta": "Variation réservée",
                    }
                ),
                hide_index=True,
                width="stretch",
            )
