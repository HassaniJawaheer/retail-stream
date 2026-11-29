import argparse
import gzip
import hashlib
import html
import json
import re
import unicodedata
from collections import Counter
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from urllib.request import urlopen

import pandas as pd

from retail_stream.catalog import Product

ROOT = Path(__file__).resolve().parents[1] / "data"
REVISION = "007fab14a0d429fb9d550085888015343c61da3d"
SOURCE = f"https://raw.githubusercontent.com/BestBuyAPIs/open-data-set/{REVISION}"
SOURCE_SHA256 = "fdc21e728a625cc00e8604ac1b8d2ac5bd522a68d8a2fea521533bdcdc8f1a2e"
EMPTY = {"", "n/a", "na", "unknown", "none", "null", "not available", "not applicable", "-", "tbd"}
EXCLUDED = re.compile(
    r"\b(?:download(?:able|s)?|gift cards?|egift|e-gift|subscription|season pass|"
    r"digital code|digital edition|digital version|digital currency|membership|"
    r"activation card|user plan|family plan|"
    r"prepaid (?:game cards?|minutes|service)|psn cards|xbox live currency|"
    r"nintendo eshop cards|google play cards|movie & music cards)\b|\bservices\b|\[digital\]",
    re.IGNORECASE,
)
FIELDS = [
    "sku",
    "name",
    "manufacturer",
    "model",
    "category",
    "description",
    "price_cents",
    "currency",
    "status",
    "source",
    "source_ref",
]


def download():
    raw = ROOT / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    for remote, local in [("products.json.gz", "products.json"), ("LICENSE", "LICENSE")]:
        target = raw / local
        if not target.exists():
            with urlopen(f"{SOURCE}/{remote}", timeout=90) as response:
                content = response.read()
            if remote.endswith(".gz"):
                content = gzip.decompress(content)
                if hashlib.sha256(content).hexdigest() != SOURCE_SHA256:
                    raise ValueError("Empreinte Best Buy inattendue.")
            temporary = target.with_suffix(".part")
            temporary.write_bytes(content)
            temporary.replace(target)
    path = raw / "products.json"
    if hashlib.sha256(path.read_bytes()).hexdigest() != SOURCE_SHA256:
        raise ValueError("La source locale ne correspond pas à la révision figée.")
    return path


def text(value):
    if not isinstance(value, str):
        return ""
    value = re.sub(r"<[^>]+>", " ", value)
    return " ".join(unicodedata.normalize("NFC", html.unescape(value)).split())


def category(value):
    if not isinstance(value, list) or not value:
        return ""
    names = []
    for item in value:
        if not isinstance(item, dict) or not text(item.get("id")) or not text(item.get("name")):
            return ""
        names.append(text(item["name"]))
    return " > ".join(names)


def cents(value, rate):
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        return None
    try:
        price = Decimal(value)
        if not price.is_finite() or price <= 0:
            return None
        result = int((price * rate * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
        return result if 0 < result <= 100_000_000 else None
    except (InvalidOperation, OverflowError, ValueError):
        return None


def prepare(path, rate):
    source = pd.DataFrame(json.loads(path.read_text(), parse_float=Decimal))
    frame = pd.DataFrame(index=source.index)
    frame["source_ref"] = source["sku"].map(
        lambda value: str(value) if type(value) is int and value > 0 else ""
    )
    frame["sku"] = "BBY-" + frame["source_ref"]
    for name in ("name", "manufacturer", "model", "description"):
        frame[name] = source[name].map(text)
    frame["category"] = source["category"].map(category)
    frame["price_cents"] = source["price"].map(lambda value: cents(value, rate)).astype("Int64")
    frame["currency"], frame["status"], frame["source"] = "EUR", "active", "bestbuy"
    reasons = [[] for _ in range(len(frame))]
    rules = {
        "INVALID_SKU": frame["source_ref"].eq(""),
        "INVALID_PRICE": frame["price_cents"].isna(),
        "NON_PHYSICAL_TYPE": ~source["type"].isin(
            ["HardGood", "Game", "Software", "Movie", "Music"]
        ),
        "NON_STOCK_PRODUCT": (frame["name"] + " " + frame["category"]).str.contains(EXCLUDED),
    }
    for field in ("name", "manufacturer", "model", "description", "category"):
        rules[f"INVALID_{field.upper()}"] = frame[field].str.casefold().isin(EMPTY)
    distinct = frame.drop_duplicates(subset=FIELDS)
    conflicting = distinct.loc[distinct.duplicated("sku", keep=False), "sku"]
    rules["CONFLICTING_SKU"] = frame["sku"].isin(conflicting)
    for reason, mask in rules.items():
        for index in frame.index[mask]:
            reasons[index].append(reason)
    accepted = frame.loc[[not value for value in reasons], FIELDS]
    duplicates = int(accepted.duplicated("sku").sum())
    accepted = accepted.drop_duplicates("sku").sort_values("sku").reset_index(drop=True)
    for row in accepted.to_dict("records"):
        Product(**row)
    rejected = frame.loc[[bool(value) for value in reasons], ["source_ref"]].copy()
    rejected["reasons"] = [";".join(value) for value in reasons if value]
    report = {
        "source_url": f"{SOURCE}/products.json",
        "source_revision": REVISION,
        "source_sha256": SOURCE_SHA256,
        "license": "CC0-1.0",
        "preparation_version": 1,
        "price_policy": {
            "source_currency_assumption": "USD (catalogue américain, devise absente du JSON)",
            "target_currency": "EUR",
            "simulation_coefficient": str(rate),
            "rounding": "ROUND_HALF_UP au centime",
            "note": "Coefficient fictif fixe, pas un taux de change actuel.",
        },
        "input_count": len(frame),
        "accepted_count": len(accepted),
        "rejected_count": len(rejected),
        "identical_duplicates_removed": duplicates,
        "rejection_reasons_overlapping": dict(Counter(r for values in reasons for r in values)),
    }
    return accepted, rejected, report


def main():
    parser = argparse.ArgumentParser(description="Télécharger et nettoyer le catalogue Best Buy.")
    parser.add_argument(
        "--eur-rate",
        type=Decimal,
        default=Decimal("0.90"),
        help="Coefficient fixe de simulation vers EUR (défaut : 0.90).",
    )
    args = parser.parse_args()
    if not args.eur_rate.is_finite() or args.eur_rate <= 0:
        parser.error("Le coefficient doit être fini et strictement positif.")
    accepted, rejected, report = prepare(download(), args.eur_rate)
    destination = ROOT / "clean"
    destination.mkdir(parents=True, exist_ok=True)
    for name, frame in [("products.csv", accepted), ("rejected.csv", rejected)]:
        temporary = destination / f"{name}.part"
        frame.to_csv(temporary, index=False, encoding="utf-8", lineterminator="\n")
        temporary.replace(destination / name)
    report["clean_sha256"] = hashlib.sha256((destination / "products.csv").read_bytes()).hexdigest()
    (destination / "report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(
        f"{report['input_count']} fiches → {len(accepted)} produits retenus, "
        f"{len(rejected)} rejetés, {report['identical_duplicates_removed']} doublons retirés."
    )
    print(f"CSV : {destination / 'products.csv'}")
    print(f"Prix EUR de simulation : coefficient fixe {args.eur_rate}. Aucun import PostgreSQL.")


if __name__ == "__main__":
    main()
