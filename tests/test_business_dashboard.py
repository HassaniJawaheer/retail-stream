from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from retail_stream.business_dashboard import load_business
from retail_stream.catalog import connect
from retail_stream.inventory import place_order

APP = str(Path(__file__).parents[1] / "src/retail_stream/dashboard.py")


def test_business_dashboard_empty(monkeypatch):
    monkeypatch.setattr(
        "retail_stream.business_dashboard.load_business", lambda: ([], [], [], [], 0)
    )
    app = AppTest.from_file(APP).run()
    assert not app.exception
    assert [metric.value for metric in app.metric] == ["0", "0", "0", "0", "0"]
    assert any("Aucun produit" in item.value for item in app.info)


@pytest.mark.integration
def test_business_dashboard_reports_unpublished_stock(operations_database, monkeypatch):
    monkeypatch.setattr(
        "retail_stream.business_dashboard.load_business", lambda: load_business(operations_database)
    )
    app = AppTest.from_file(APP).run()
    assert not app.exception
    assert len(app.dataframe[0].value) == 16
    assert any("opérations récentes" in item.value for item in app.info)


@pytest.mark.integration
def test_safety_stock_distinguishes_unreserved_and_reservable(operations_database, monkeypatch):
    with connect(operations_database) as conn:
        conn.execute("UPDATE inventory SET safety_stock=3 WHERE sku='SKU-001'")
        conn.execute("UPDATE products SET status='inactive' WHERE sku='SKU-002'")
    refused = place_order("too-many-buffer", "c", [("SKU-001", 18)], operations_database)
    assert refused["reason"] == "INSUFFICIENT_STOCK"
    accepted = place_order("keep-buffer", "c", [("SKU-001", 17)], operations_database)
    assert accepted["status"] == "reserved"
    with connect(operations_database) as conn:
        conn.execute("""INSERT INTO inventory_projection
            SELECT warehouse_id,sku,physical,reserved,physical-reserved,version,now()
            FROM inventory""")
    stocks, *_ = load_business(operations_database)
    stock = next(row for row in stocks if row["sku"] == "SKU-001")
    assert stock["available"] == stock["operational_unreserved"] == 3
    assert stock["operational_reservable"] == 0
    assert not stock["lag"]
    monkeypatch.setattr(
        "retail_stream.business_dashboard.load_business", lambda: load_business(operations_database)
    )
    app = AppTest.from_file(APP).run()
    assert not app.exception
    assert "En entrepôt" in app.dataframe[0].value.columns
    assert "Quantité réservable" in app.dataframe[0].value.columns
    assert any("1 produits actifs sans quantité disponible" in item.value for item in app.warning)
    app.selectbox(key="stock_status").set_value("Inactif").run()
    assert len(app.dataframe[0].value) == 1
    assert app.dataframe[0].value.iloc[0]["Référence"] == "SKU-002"


def test_refusal_totals_and_refresh(monkeypatch):
    metrics = [
        {
            "event_type": "order_rejected",
            "event_count": 2,
            "reason": "INSUFFICIENT_STOCK",
            "window_start": "2026-01-01T10:00:00Z",
        },
        {
            "event_type": "order_rejected",
            "event_count": 3,
            "reason": "INSUFFICIENT_STOCK",
            "window_start": "2026-01-01T10:01:00Z",
        },
        {
            "event_type": "order_rejected",
            "event_count": 1,
            "reason": "PRODUCT_NOT_SELLABLE",
            "window_start": "2026-01-01T10:01:00Z",
        },
        {
            "event_type": "order_reserved",
            "event_count": 14,
            "reason": "",
            "window_start": "2026-01-01T10:01:00Z",
        },
    ]
    monkeypatch.setattr(
        "retail_stream.business_dashboard.load_business", lambda: ([], metrics, [], [], 0)
    )
    app = AppTest.from_file(APP).run()
    assert not app.exception
    assert app.dataframe[0].value.set_index("Motif")["Refus"].to_dict() == {
        "Stock insuffisant": 5,
        "Produit indisponible à la vente": 1,
    }
    assert any("30.0 %" in caption.value for caption in app.caption)
    app.selectbox(key="refresh").set_value("Manuelle").run()
    app.button[0].click().run()
    assert not app.exception
    assert app.selectbox(key="refresh").value == "Manuelle"


def test_stock_search_is_literal_and_filters_combine():
    import pandas as pd

    from retail_stream.business_dashboard import filter_stock

    frame = pd.DataFrame(
        [
            {
                "sku": "BBY-1",
                "name": "Casque [bleu]",
                "status": "active",
                "operational_reservable": 3,
            },
            {
                "sku": "BBY-2",
                "name": "Casque noir",
                "status": "inactive",
                "operational_reservable": 4,
            },
            {
                "sku": "BBY-3",
                "name": "Casque blanc",
                "status": "active",
                "operational_reservable": 0,
            },
        ]
    )
    assert filter_stock(frame, "[", "Tous", "Toutes")["sku"].tolist() == ["BBY-1"]
    assert filter_stock(frame, "CASQUE", "Actif", "Indisponibles")["sku"].tolist() == ["BBY-3"]
    assert filter_stock(frame, "bby-2", "Tous", "Disponibles").empty


def test_replenishment_and_movement_display(monkeypatch):
    replenishments = [
        {
            "sku": "BBY-1",
            "quantity": 20,
            "requested_at": "2026-01-01T10:00:00Z",
            "received_at": None,
        }
    ]
    movements = [
        {
            "sku": "BBY-1",
            "window_start": "2026-01-01T10:00:00Z",
            "reason": "receipt",
            "movement_count": 1,
            "physical_delta": 20,
            "reserved_delta": 0,
        }
    ]
    monkeypatch.setattr(
        "retail_stream.business_dashboard.load_business",
        lambda: ([], [], replenishments, movements, 0),
    )
    app = AppTest.from_file(APP).run()
    assert not app.exception
    assert app.dataframe[0].value.iloc[0]["Statut"] == "En attente"
    assert app.dataframe[1].value.iloc[0]["Motif"] == "Réapprovisionnement"
