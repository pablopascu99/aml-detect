import ast
import json
import re
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


BASE = Path(__file__).resolve().parent
SOURCE = BASE / "original" / "AMLNet_v2_transactions.csv"
OUTPUT = BASE
CHUNK_SIZE = 100_000

TIMESTAMP_RE = re.compile(r"timestamp': datetime\.datetime\(([^)]*)\)")

TYPOLOGY_DETAIL_COLUMNS = {
    "transaction_id": "string",
    "laundering_typology": "string",
    "sophistication": "string",
    "structuring_threshold_proximity": "Float64",
    "structuring_pattern_size": "Int64",
    "integration_type": "string",
    "integration_sector": "string",
    "integration_location": "string",
    "integration_legitimacy_score": "Float64",
    "integration_detection_risk": "string",
    "integration_total_amount": "Float64",
    "integration_num_sources": "Int64",
    "integration_average_amount": "Float64",
    "layering_num_layers": "Int64",
    "layering_total_accounts": "Int64",
    "layering_layers": "string",
}


def extract_timestamp(value):
    if pd.isna(value):
        return pd.NaT
    match = TIMESTAMP_RE.search(str(value))
    if not match:
        return pd.NaT
    try:
        parts = [int(part.strip()) for part in match.group(1).split(",")[:6]]
        return pd.Timestamp(*parts)
    except (TypeError, ValueError):
        return pd.NaT


def extract_metadata(metadata):
    values = metadata.fillna("").astype(str)
    timestamp = values.map(extract_timestamp)

    patterns = {
        "city": r"'city': '([^']*)'",
        "state": r"'state': '([^']*)'",
        "country": r"'country': '([^']*)'",
        "postcode": r"'postcode': '([^']*)'",
        "device_type": r"'type': '([^']*)'",
        "device_os": r"'os': '([^']*)'",
        "ip_address": r"'ip_address': '([^']*)'",
        "payment_method": r"'payment_method': '([^']*)'",
        "amount_vs_average": r"'amount_vs_average': ([0-9.]+)",
        "customer_risk_score": r"'customer_risk_score': ([0-9.]+)",
        "category_risk": r"'category_risk': '([^']*)'",
        "risk_score": r"'risk_score': ([0-9.]+)",
        "unusual_time": r"'unusual_time': (True|False)",
        "unusual_location": r"'unusual_location': (True|False)",
        "sender_degree": r"'sender_degree': ([0-9.]+)",
        "sender_clustering": r"'sender_clustering': ([0-9.]+)",
        "merchant_id": r"'merchant_id': '([^']*)'",
        "merchant_category": r"'merchant_info': \{[^}]*'category': '([^']*)'",
        "merchant_risk_level": r"'merchant_info': \{[^}]*'risk_level': '([^']*)'",
        "merchant_avg_transaction": r"'merchant_info': \{[^}]*'avg_transaction': ([0-9.]+)",
    }
    numeric = {
        "amount_vs_average", "customer_risk_score", "risk_score", "sender_degree",
        "sender_clustering", "merchant_avg_transaction",
    }

    result = {"timestamp": timestamp}
    for name, pattern in patterns.items():
        extracted = values.str.extract(pattern, expand=False)
        if name in numeric:
            result[name] = pd.to_numeric(extracted, errors="coerce")
        elif name in {"unusual_time", "unusual_location"}:
            result[name] = extracted.map({"True": True, "False": False})
        else:
            result[name] = extracted
    return pd.DataFrame(result, index=metadata.index)


def parse_metadata(value):
    # datetime.datetime(...) is not a literal; turn it into a tuple so literal_eval accepts it
    return ast.literal_eval(str(value).replace("datetime.datetime(", "("))


def extract_typology_details(chunk, transaction_ids):
    # Typology-specific keys only exist on laundering rows, so parsing is restricted to them
    mask = pd.to_numeric(chunk["isMoneyLaundering"], errors="coerce").fillna(0) == 1
    records = []
    for index in chunk.index[mask]:
        data = parse_metadata(chunk.at[index, "metadata"])
        row = {
            "transaction_id": transaction_ids.at[index],
            "laundering_typology": chunk.at[index, "laundering_typology"],
        }
        if "structuring" in data:
            info = data["structuring"]
            row["sophistication"] = info.get("sophistication")
            row["structuring_threshold_proximity"] = info.get("threshold_proximity")
            row["structuring_pattern_size"] = info.get("pattern_size")
        if "integration_info" in data:
            info = data["integration_info"]
            row["sophistication"] = data.get("sophistication")
            row["integration_type"] = info.get("type")
            row["integration_sector"] = info.get("sector")
            row["integration_location"] = info.get("location")
            row["integration_legitimacy_score"] = info.get("legitimacy_score")
            row["integration_detection_risk"] = info.get("detection_risk")
            row["integration_total_amount"] = info.get("total_amount")
            row["integration_num_sources"] = info.get("num_sources")
            row["integration_average_amount"] = info.get("average_amount")
        if "layering" in data:
            layers = data["layering"]
            row["sophistication"] = data.get("layering_sophistication")
            row["layering_num_layers"] = len(layers)
            row["layering_total_accounts"] = sum(layer.get("num_accounts", 0) for layer in layers)
            row["layering_layers"] = json.dumps(layers)
        records.append(row)

    frame = pd.DataFrame(records, columns=list(TYPOLOGY_DETAIL_COLUMNS))
    return frame.astype(TYPOLOGY_DETAIL_COLUMNS)


def prepare_directories():
    for name in ("transactions", "enrichment", "labels", "validation"):
        directory = OUTPUT / name
        directory.mkdir(parents=True, exist_ok=True)
        for suffix in (".csv", ".parquet"):
            target = directory / f"{name}{suffix}"
            if target.exists():
                target.unlink()
    for suffix in (".csv", ".parquet"):
        target = OUTPUT / "labels" / f"typology_details{suffix}"
        if target.exists():
            target.unlink()


def main():
    if not SOURCE.exists():
        raise FileNotFoundError(f"Source file not found: {SOURCE}")

    prepare_directories()
    csv_paths = {
        "transactions": OUTPUT / "transactions" / "transactions.csv",
        "enrichment": OUTPUT / "enrichment" / "enrichment.csv",
        "labels": OUTPUT / "labels" / "labels.csv",
    }
    parquet_paths = {
        "transactions": OUTPUT / "transactions" / "transactions.parquet",
        "enrichment": OUTPUT / "enrichment" / "enrichment.parquet",
        "labels": OUTPUT / "labels" / "labels.parquet",
    }
    parquet_writers = {}
    csv_initialized = {name: False for name in csv_paths}
    typology_details = []
    quality = {
        "source_file": str(SOURCE),
        "source_bytes": SOURCE.stat().st_size,
        "rows": 0,
        "timestamp_missing": 0,
        "metadata_missing": 0,
        "merchant_info_present": 0,
        "fraud_probability_missing": 0,
        "balance_inconsistencies": 0,
        "labels": {},
        "typologies": {},
        "typology_details_rows": 0,
    }

    try:
        for chunk in pd.read_csv(SOURCE, chunksize=CHUNK_SIZE, low_memory=False):
            start = quality["rows"]
            row_ids = pd.Series(range(start, start + len(chunk)), index=chunk.index)
            transaction_ids = row_ids.map(lambda value: f"tx_{value:010d}")
            metadata = extract_metadata(chunk["metadata"])

            transactions = pd.DataFrame({
                "transaction_id": transaction_ids,
                "source_row_number": row_ids + 2,
                "timestamp": metadata["timestamp"],
                "type": chunk["type"].astype("string"),
                "amount": pd.to_numeric(chunk["amount"], errors="coerce"),
                "category": chunk["category"].astype("string"),
                "nameOrig": chunk["nameOrig"].astype("string"),
                "nameDest": chunk["nameDest"].astype("string"),
                "oldbalanceOrg": pd.to_numeric(chunk["oldbalanceOrg"], errors="coerce"),
                "newbalanceOrig": pd.to_numeric(chunk["newbalanceOrig"], errors="coerce"),
            })

            enrichment = metadata.drop(columns=["timestamp"])
            enrichment.insert(0, "transaction_id", transaction_ids)

            labels = pd.DataFrame({
                "transaction_id": transaction_ids,
                "isFraud": pd.to_numeric(chunk["isFraud"], errors="coerce").astype("Int8"),
                "isMoneyLaundering": pd.to_numeric(chunk["isMoneyLaundering"], errors="coerce").astype("Int8"),
                "laundering_typology": chunk["laundering_typology"].astype("string"),
                "fraud_probability": pd.to_numeric(chunk["fraud_probability"], errors="coerce"),
            })

            typology_details.append(extract_typology_details(chunk, transaction_ids))

            outputs = {
                "transactions": transactions,
                "enrichment": enrichment,
                "labels": labels,
            }
            for name, frame in outputs.items():
                frame.to_csv(csv_paths[name], mode="a", header=not csv_initialized[name], index=False)
                csv_initialized[name] = True
                table = pa.Table.from_pandas(frame, preserve_index=False)
                if name not in parquet_writers:
                    parquet_writers[name] = pq.ParquetWriter(parquet_paths[name], table.schema, compression="snappy")
                else:
                    table = table.cast(parquet_writers[name].schema)
                parquet_writers[name].write_table(table)

            quality["rows"] += len(chunk)
            quality["timestamp_missing"] += int(metadata["timestamp"].isna().sum())
            quality["metadata_missing"] += int(chunk["metadata"].isna().sum())
            quality["merchant_info_present"] += int(metadata["merchant_id"].notna().sum())
            quality["fraud_probability_missing"] += int(labels["fraud_probability"].isna().sum())
            quality["balance_inconsistencies"] += int(
                ((transactions["oldbalanceOrg"] - transactions["amount"] - transactions["newbalanceOrig"]).abs() > 1e-6).sum()
            )
            for value, count in chunk["isMoneyLaundering"].value_counts(dropna=False).items():
                key = "null" if pd.isna(value) else str(value)
                quality["labels"][key] = quality["labels"].get(key, 0) + int(count)
            for value, count in chunk["laundering_typology"].value_counts(dropna=False).items():
                key = "null" if pd.isna(value) else str(value)
                quality["typologies"][key] = quality["typologies"].get(key, 0) + int(count)
    finally:
        for writer in parquet_writers.values():
            writer.close()

    details = pd.concat(typology_details, ignore_index=True)
    details.to_csv(OUTPUT / "labels" / "typology_details.csv", index=False)
    pq.write_table(
        pa.Table.from_pandas(details, preserve_index=False),
        OUTPUT / "labels" / "typology_details.parquet",
        compression="snappy",
    )
    quality["typology_details_rows"] = int(len(details))

    quality_path = OUTPUT / "validation" / "quality_report.json"
    quality_path.write_text(json.dumps(quality, indent=2), encoding="utf-8")
    print(json.dumps({"output": str(OUTPUT), **quality}, indent=2))


if __name__ == "__main__":
    main()