"""Transforma las capas normalizadas (contexto australiano) en un dataset europeo.

Entrada: transactions/, enrichment/, labels/ generados por prepare_aml_dataset.py.
Salida:  las mismas capas sobrescritas (CSV + Parquet), reference/account_directory.csv con la
         correspondencia id original -> IBAN/pais, y validation/europeanization_report.json.

Principios: mismos transaction_id, mismas etiquetas, importes sin convertir (ver README),
un pais/ciudad fijo por cuenta derivado de las comunidades del grafo de transacciones.
"""
import json
import string
from pathlib import Path

import networkx as nx
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from eu_catalog import (
    COUNTRIES, CURRENCY, EU_EEA, EU_TARGET_SHARES, HIGH_RISK_COUNTRIES, HIGH_RISK_SHARE,
    PAYMENT_METHOD_MAP, THIRD_COUNTRIES, THIRD_COUNTRY_SHARE, TYPE_MAP,
)


BASE = Path(__file__).resolve().parent
SEED = 42
LOUVAIN_RESOLUTION = 1.0

HIGH_RISK_LIST = {
    line.strip() for line in (BASE / "reference" / "high_risk_third_countries.txt").read_text(encoding="utf-8").splitlines()
    if line.strip() and not line.startswith("#")
}


# --------------------------------------------------------------------------- IBAN

def iban_check_digits(country, bban):
    rearranged = bban + country + "00"
    numeric = "".join(str(int(ch, 36)) for ch in rearranged)
    return f"{98 - int(numeric) % 97:02d}"


def make_account_number(country, rng):
    length = COUNTRIES[country][0]
    if length is None:
        # Country without IBAN: synthetic national account number prefixed with the ISO code
        return country + "-" + "".join(rng.choice(list(string.digits), size=16))
    bban = "".join(rng.choice(list(string.digits), size=length))
    return f"{country}{iban_check_digits(country, bban)}{bban}"


def make_postcode(template, rng):
    out = []
    for ch in template:
        if ch == "#":
            out.append(str(rng.integers(0, 10)))
        elif ch == "@":
            out.append(rng.choice(list(string.ascii_uppercase)))
        else:
            out.append(ch)
    return "".join(out)


# --------------------------------------------------------------------------- Country assignment

def detect_communities(transactions):
    customer_edges = transactions[transactions["nameDest"].str.startswith("C")]
    weights = customer_edges.groupby(["nameOrig", "nameDest"]).size().reset_index(name="w")
    graph = nx.Graph()
    graph.add_weighted_edges_from(weights.itertuples(index=False, name=None))
    communities = nx.community.louvain_communities(graph, weight="w", seed=SEED, resolution=LOUVAIN_RESOLUTION)
    return [sorted(c) for c in communities], graph.number_of_nodes()


def assign_countries(communities, total_accounts, laundering_destinations):
    """Packs whole communities into countries so most edges stay domestic.

    The smallest communities become third-country accounts; among them, those with the highest
    density of laundering destinations are placed in high-risk jurisdictions (mild, documented bias).
    """
    by_size = sorted(communities, key=len)
    third_pool, used = [], 0
    for community in by_size:
        if used + len(community) > (THIRD_COUNTRY_SHARE + HIGH_RISK_SHARE) * total_accounts:
            break
        third_pool.append(community)
        used += len(community)
    eu_pool = [c for c in communities if c not in third_pool]

    def ml_density(community):
        return sum(1 for account in community if account in laundering_destinations) / len(community)

    assignment = {}
    third_pool.sort(key=ml_density, reverse=True)
    high_risk_budget = HIGH_RISK_SHARE * total_accounts
    filled_hr, filled_tc = {c: 0 for c in HIGH_RISK_COUNTRIES}, {c: 0 for c in THIRD_COUNTRIES}
    placed_hr = 0
    for community in third_pool:
        if placed_hr + len(community) <= high_risk_budget:
            target = min(filled_hr, key=filled_hr.get)
            filled_hr[target] += len(community)
            placed_hr += len(community)
        else:
            target = min(filled_tc, key=filled_tc.get)
            filled_tc[target] += len(community)
        assignment.update({account: target for account in community})

    eu_accounts = sum(len(c) for c in eu_pool)
    filled_eu = {c: 0 for c in EU_TARGET_SHARES}
    for community in sorted(eu_pool, key=len, reverse=True):
        target = max(EU_TARGET_SHARES, key=lambda c: EU_TARGET_SHARES[c] * eu_accounts - filled_eu[c])
        filled_eu[target] += len(community)
        assignment.update({account: target for account in community})
    community_id = {account: idx for idx, community in enumerate(communities) for account in community}
    return assignment, community_id


def build_directory(transactions, country_of, community_id, rng):
    customers = sorted(country_of)
    merchants = sorted(transactions.loc[transactions["nameDest"].str.startswith("M"), "nameDest"].unique())

    # A merchant lives in one of its payers' countries, drawn proportionally to where its payers are
    payer_countries = (
        transactions[transactions["nameDest"].isin(merchants)]
        .assign(country=lambda d: d["nameOrig"].map(country_of))
        .groupby("nameDest")["country"].value_counts()
    )
    merchant_country = {}
    for merchant in merchants:
        counts = payer_countries[merchant]
        merchant_country[merchant] = rng.choice(counts.index.to_numpy(), p=counts.to_numpy() / counts.sum())

    rows = []
    for account in customers + merchants:
        kind = "merchant" if account.startswith("M") else "customer"
        country = merchant_country[account] if kind == "merchant" else country_of[account]
        cities = COUNTRIES[country][1]
        weights = np.array([c[3] for c in cities], dtype=float)
        city, region, template, _ = cities[rng.choice(len(cities), p=weights / weights.sum())]
        rows.append({
            "account_id": account,
            "iban": make_account_number(country, rng),
            "kind": kind,
            "country": country,
            "city": city,
            "region": region,
            "postcode": make_postcode(template, rng),
            "is_eu": country in EU_EEA,
            "is_high_risk_third_country": country in HIGH_RISK_LIST,
            "community": community_id.get(account, -1),
        })
    directory = pd.DataFrame(rows)
    assert directory["iban"].is_unique, "IBAN collision"
    return directory


# --------------------------------------------------------------------------- Transform layers

def transform(transactions, enrichment, details, directory):
    by_id = directory.set_index("account_id")
    orig, dest = by_id.loc[transactions["nameOrig"]], by_id.loc[transactions["nameDest"]]

    tx = transactions.copy()
    tx["type"] = tx["type"].map(TYPE_MAP).astype("string")
    tx["currency"] = CURRENCY
    tx["nameOrig"] = orig["iban"].to_numpy()
    tx["nameDest"] = dest["iban"].to_numpy()
    tx = tx[["transaction_id", "source_row_number", "timestamp", "type", "amount", "currency", "category",
             "nameOrig", "nameDest", "oldbalanceOrg", "newbalanceOrig"]]

    en = enrichment.copy()
    en["city"] = orig["city"].to_numpy()
    en["region"] = orig["region"].to_numpy()
    en["country"] = orig["country"].to_numpy()
    en["postcode"] = orig["postcode"].to_numpy()
    en["payment_method"] = en["payment_method"].map(PAYMENT_METHOD_MAP)
    en["counterparty_country"] = dest["country"].to_numpy()
    en["counterparty_is_eu"] = dest["is_eu"].to_numpy()
    en["counterparty_is_high_risk"] = dest["is_high_risk_third_country"].to_numpy()
    en["is_cross_border"] = en["country"] != en["counterparty_country"]
    # The original merchant_id was a random M-id unrelated to nameDest; the real merchant is the destination
    has_merchant = en["merchant_id"].notna().to_numpy()
    en.loc[has_merchant, "merchant_id"] = dest["iban"].to_numpy()[has_merchant]
    en = en.drop(columns=["state"])
    front = ["transaction_id", "city", "region", "country", "postcode", "counterparty_country",
             "counterparty_is_eu", "counterparty_is_high_risk", "is_cross_border"]
    en = en[front + [c for c in en.columns if c not in front]]

    # Integration destinations move to the originating account's city
    det = details.copy()
    has_location = det["integration_location"].notna()
    origin_city = transactions.set_index("transaction_id")["nameOrig"].map(by_id["city"])
    det.loc[has_location, "integration_location"] = det.loc[has_location, "transaction_id"].map(origin_city).to_numpy()
    return tx, en, det


def write_layer(frame, folder, name):
    frame.to_csv(BASE / folder / f"{name}.csv", index=False)
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), BASE / folder / f"{name}.parquet", compression="snappy")


def main():
    transactions = pd.read_parquet(BASE / "transactions" / "transactions.parquet")
    if "currency" in transactions.columns:
        raise SystemExit("Las capas ya están europeizadas; vuelve a ejecutar prepare_aml_dataset.py antes de repetir.")
    enrichment = pd.read_parquet(BASE / "enrichment" / "enrichment.parquet")
    labels = pd.read_parquet(BASE / "labels" / "labels.parquet")
    details = pd.read_parquet(BASE / "labels" / "typology_details.parquet")

    rng = np.random.default_rng(SEED)
    communities, total_accounts = detect_communities(transactions)
    laundering_ids = set(labels.loc[labels["isMoneyLaundering"] == 1, "transaction_id"])
    laundering_destinations = set(transactions.loc[transactions["transaction_id"].isin(laundering_ids), "nameDest"])
    country_of, community_id = assign_countries(communities, total_accounts, laundering_destinations)
    directory = build_directory(transactions, country_of, community_id, rng)

    tx, en, det = transform(transactions, enrichment, details, directory)
    write_layer(tx, "transactions", "transactions")
    write_layer(en, "enrichment", "enrichment")
    write_layer(det, "labels", "typology_details")
    (BASE / "reference").mkdir(exist_ok=True)
    directory.to_csv(BASE / "reference" / "account_directory.csv", index=False)

    ml = en["transaction_id"].isin(laundering_ids)
    report = {
        "seed": SEED,
        "louvain_resolution": LOUVAIN_RESOLUTION,
        "communities": len(communities),
        "accounts": {"customers": int((directory["kind"] == "customer").sum()), "merchants": int((directory["kind"] == "merchant").sum())},
        "accounts_by_country": directory.loc[directory["kind"] == "customer", "country"].value_counts().to_dict(),
        "transactions_by_type": tx["type"].value_counts().to_dict(),
        "domestic_share": round(float((~en["is_cross_border"]).mean()), 4),
        "domestic_share_laundering": round(float((~en.loc[ml, "is_cross_border"]).mean()), 4),
        "counterparty_eu_share": round(float(en["counterparty_is_eu"].mean()), 4),
        "counterparty_high_risk_share": round(float(en["counterparty_is_high_risk"].mean()), 4),
        "counterparty_high_risk_share_laundering": round(float(en.loc[ml, "counterparty_is_high_risk"].mean()), 4),
    }
    (BASE / "validation" / "europeanization_report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
