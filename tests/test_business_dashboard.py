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
    assert [metric.value for metric in app.metric] == ["0", "0", "0", "0"]
    assert any("Aucun produit" in item.value for item in app.info)


@pytest.mark.integration
def test_business_dashboard_reports_unpublished_stock(operations_database, monkeypatch):
    monkeypatch.setattr(
        "retail_stream.business_dashboard.load_business", lambda: load_business(operations_database)
    )
    app = AppTest.from_file(APP).run()
    assert not app.exception
    assert len(app.dataframe[0].value) == 16
    assert any("16 événements" in item.value for item in app.info)
    assert any("16 produits" in item.value for item in app.warning)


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
    assert "Non réservé observé" in app.dataframe[0].value.columns
    assert "Réservable opérationnel" in app.dataframe[0].value.columns
    captions = " ".join(item.value for item in app.caption)
    assert "1 produits actifs sans quantité réservable" in captions
    assert "1 produits hors vente" in captions
