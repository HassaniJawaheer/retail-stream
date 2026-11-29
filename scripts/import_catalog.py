import argparse
import csv
import json
import random
from dataclasses import asdict
from importlib.resources import files
from pathlib import Path

from retail_stream.catalog import Product, connect, migrate
from retail_stream.config import DATABASE_URL, WAREHOUSE_ID
from retail_stream.inventory import initialize_stock

DEFAULT_CSV = Path(__file__).resolve().parents[1] / "data/clean/products.csv"


def select_products(path, count, seed):
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    products = []
    for row in rows:
        row["price_cents"] = int(row["price_cents"])
        product = Product(**row)
        if product.source != "bestbuy":
            raise ValueError("Le CSV doit contenir uniquement des produits Best Buy.")
        products.append(product)
    if len({p.sku for p in products}) != len(products):
        raise ValueError("Références dupliquées dans le CSV.")
    if count <= 0 or count > len(products):
        raise ValueError("Nombre de produits invalide.")
    selected = random.Random(seed).sample(sorted(products, key=lambda p: p.sku), count)
    return sorted(selected, key=lambda p: p.sku)


def import_products(products, initial_stock=20, dsn=DATABASE_URL):
    if initial_stock < 0:
        raise ValueError("Stock initial négatif.")
    migrate(dsn)
    demo = json.loads(files("retail_stream").joinpath("seed_products.json").read_text())
    inserted = 0
    with connect(dsn) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(current_schema()),7091)")
        conn.execute(
            "INSERT INTO warehouses VALUES (%s,%s) ON CONFLICT DO NOTHING",
            (WAREHOUSE_ID, "Corbeil-Essonnes"),
        )
        for product in products:
            values = asdict(product)
            values["product_id"] = product.product_id
            existing = conn.execute(
                "SELECT source,source_ref FROM products WHERE sku=%s FOR UPDATE",
                (product.sku,),
            ).fetchone()
            if existing:
                if (existing["source"], existing["source_ref"]) != (
                    product.source,
                    product.source_ref,
                ):
                    raise ValueError(f"Référence déjà utilisée : {product.sku}")
                continue
            conn.execute(
                """INSERT INTO products
                (product_id,sku,name,manufacturer,model,category,description,price_cents,
                 currency,status,source,source_ref)
                VALUES (%(product_id)s,%(sku)s,%(name)s,%(manufacturer)s,%(model)s,
                        %(category)s,%(description)s,%(price_cents)s,%(currency)s,
                        %(status)s,%(source)s,%(source_ref)s)""",
                values,
            )
            initialize_stock(conn, product.sku, initial_stock)
            inserted += 1
        deactivated = conn.execute(
            """UPDATE products SET status='inactive',version=version+1,updated_at=now()
            WHERE sku=ANY(%s) AND manufacturer='RetailStream Demo'
            AND source IS NULL AND status='active'""",
            ([row["sku"] for row in demo],),
        ).rowcount
    return inserted, deactivated


def main():
    parser = argparse.ArgumentParser(description="Importer une sélection du catalogue Best Buy.")
    parser.add_argument("--file", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--initial-stock", type=int, default=20)
    args = parser.parse_args()
    products = select_products(args.file, args.count, args.seed)
    inserted, deactivated = import_products(products, args.initial_stock)
    print(
        f"{len(products)} produits sélectionnés : {inserted} importés, "
        f"{len(products) - inserted} déjà présents."
    )
    print(f"{deactivated} produits fictifs désactivés. Historiques et stocks existants conservés.")


if __name__ == "__main__":
    main()
