import json
from datetime import date, timedelta
from pathlib import Path

import pandas as pd


BASE = Path(__file__).resolve().parent
SAMPLES_DIR = BASE.parent / "samples"
SEED = 42
NORMAL_ACCOUNTS_IN_CASES = 150
REALTIME_SHIFT_YEARS = 1
REALTIME_WINDOW_DAYS = 7


def realtime_window():
    # Same calendar mapping the injector uses in REPLAY_MODE=realtime (today - N years)
    today = date.today()
    start = today.replace(year=today.year - REALTIME_SHIFT_YEARS)
    return pd.Timestamp(start), pd.Timestamp(start + timedelta(days=REALTIME_WINDOW_DAYS))


def time_window(start, end):
    def select(df):
        return df[(df["timestamp"] >= start) & (df["timestamp"] < end)]
    return select


def laundering_cases(df):
    laundering = df[df["isMoneyLaundering"] == 1]
    laundering_accounts = set(laundering["nameOrig"])
    normal_pool = sorted(set(df["nameOrig"]) - laundering_accounts - set(laundering["nameDest"]))
    normal_accounts = set(pd.Series(normal_pool).sample(NORMAL_ACCOUNTS_IN_CASES, random_state=SEED))
    return df[df["nameOrig"].isin(laundering_accounts | normal_accounts)]


SAMPLES = {
    "smoke_day": {
        "description": "Un dia completo de actividad (2025-10-17). Pensado para pruebas rapidas del inyector.",
        "select": time_window("2025-10-17", "2025-10-18"),
    },
    "dev_week": {
        "description": "Una semana completa (2025-10-20 a 2025-10-26) con las tres tipologias presentes. Replay cronologico realista.",
        "select": time_window("2025-10-20", "2025-10-27"),
    },
    "laundering_cases": {
        "description": (
            "Todos los casos de blanqueo mas el historial completo de sus cuentas origen, "
            f"y {NORMAL_ACCOUNTS_IN_CASES} cuentas normales aleatorias (seed {SEED}) como negativos."
        ),
        "select": laundering_cases,
    },
    "realtime_week": {
        "description": (
            f"Ventana rodante de {REALTIME_WINDOW_DAYS} dias que empieza hoy menos {REALTIME_SHIFT_YEARS} ano "
            f"({realtime_window()[0].date()} a {realtime_window()[1].date()}). "
            "Para REPLAY_MODE=realtime; regenerar cada semana."
        ),
        "select": time_window(*realtime_window()),
    },
}


def load_layers():
    transactions = pd.read_parquet(BASE / "transactions" / "transactions.parquet")
    enrichment = pd.read_parquet(BASE / "enrichment" / "enrichment.parquet")
    labels = pd.read_parquet(BASE / "labels" / "labels.parquet")
    details = pd.read_parquet(BASE / "labels" / "typology_details.parquet")
    return transactions, enrichment, labels, details


def write_sample(name, spec, transactions, enrichment, labels, details):
    joined = transactions.merge(labels[["transaction_id", "isMoneyLaundering", "laundering_typology"]], on="transaction_id")
    selected = spec["select"](joined).sort_values(["timestamp", "transaction_id"])
    if selected.empty:
        print(f"{name}: sin filas para el criterio, se omite")
        return None
    order = selected["transaction_id"].reset_index(drop=True)

    def subset(frame):
        frame = frame[frame["transaction_id"].isin(order)]
        return frame.set_index("transaction_id").reindex(order[order.isin(frame["transaction_id"])]).reset_index()

    target = SAMPLES_DIR / name
    target.mkdir(parents=True, exist_ok=True)
    outputs = {
        "transactions.csv": subset(transactions),
        "enrichment.csv": subset(enrichment),
        "labels.csv": subset(labels),
        "typology_details.csv": subset(details),
    }
    for filename, frame in outputs.items():
        frame.to_csv(target / filename, index=False)

    manifest = {
        "name": name,
        "description": spec["description"],
        "rows": int(len(selected)),
        "timestamp_min": selected["timestamp"].min().isoformat(),
        "timestamp_max": selected["timestamp"].max().isoformat(),
        "accounts_orig": int(selected["nameOrig"].nunique()),
        "accounts_dest": int(selected["nameDest"].nunique()),
        "laundering_rows": int(selected["isMoneyLaundering"].sum()),
        "typologies": selected.loc[selected["isMoneyLaundering"] == 1, "laundering_typology"].value_counts().to_dict(),
        "files": {filename: {"rows": int(len(frame)), "bytes": (target / filename).stat().st_size} for filename, frame in outputs.items()},
    }
    (target / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main():
    layers = load_layers()
    summary = [write_sample(name, spec, *layers) for name, spec in SAMPLES.items()]
    for manifest in summary:
        if manifest is None:
            continue
        total_mb = sum(info["bytes"] for info in manifest["files"].values()) / 1024 / 1024
        print(f"{manifest['name']}: {manifest['rows']} rows, {manifest['laundering_rows']} laundering, {total_mb:.1f} MB")


if __name__ == "__main__":
    main()
