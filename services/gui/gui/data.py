"""Capa de datos de la interfaz.

Dos orígenes con la misma interfaz:
- LiveSource: detecciones desde Kafka y contexto desde Neo4j (el sistema real).
- DemoSource: lee samples/ y simula las detecciones a partir de las etiquetas
  del dataset. Solo sirve para ver la interfaz sin levantar el stack.
"""
import json
import uuid
import pandas as pd

DETECTION_COLUMNS = [
    "detection_id", "detected_at", "typology", "severity", "account",
    "rule", "transaction_id", "amount", "nameDest", "evidence",
]
EDGE_COLUMNS = ["src", "dst", "count", "total_amount"]
TX_COLUMNS = ["transaction_id", "timestamp", "direction", "counterparty", "amount", "type", "category"]


def parse_detection(payload):
    """Convierte un evento detection.v1 en una fila plana. Devuelve None si no es válido."""
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = json.loads(payload.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None
    if not isinstance(payload, dict) or "detection_id" not in payload:
        return None
    evidence = payload.get("evidence") or {}
    return {
        "detection_id": payload.get("detection_id"),
        "detected_at": payload.get("detected_at"),
        "typology": payload.get("typology"),
        "severity": payload.get("severity"),
        "account": payload.get("account"),
        "rule": payload.get("rule"),
        "transaction_id": evidence.get("transaction_id"),
        "amount": evidence.get("amount"),
        "nameDest": evidence.get("nameDest"),
        "evidence": evidence,
    }


def detections_frame(rows):
    """Construye el DataFrame de detecciones, sin duplicados por detection_id."""
    frame = pd.DataFrame([r for r in rows if r], columns=DETECTION_COLUMNS)
    if frame.empty:
        return frame
    frame["detected_at"] = pd.to_datetime(frame["detected_at"], utc=True, errors="coerce")
    frame["amount"] = pd.to_numeric(frame["amount"], errors="coerce")
    frame = frame.drop_duplicates("detection_id", keep="last")
    return frame.sort_values("detected_at", ascending=False).reset_index(drop=True)


class DemoSource:
    name = "demo"
    label = "Demo (datos de samples/)"

    SEVERITY = {"integration": "high", "layering": "high", "structuring": "medium"}

    def __init__(self, settings):
        base = settings.samples_dir / settings.demo_sample
        tx = pd.read_csv(base / "transactions.csv")
        enr = pd.read_csv(base / "enrichment.csv")
        lab = pd.read_csv(base / "labels.csv")
        self.tx = tx.merge(enr, on="transaction_id", how="left")
        self.labels = lab
        self.tx["timestamp"] = pd.to_datetime(self.tx["timestamp"])

    def detections(self):
        lab = self.labels[self.labels["isMoneyLaundering"] == 1]
        sel = self.tx.merge(lab[["transaction_id", "laundering_typology"]], on="transaction_id")
        rows = []
        for r in sel.itertuples():
            typ = str(r.laundering_typology).lower()
            rows.append({
                "detection_id": "demo_" + r.transaction_id,
                "detected_at": r.timestamp.tz_localize("Europe/Madrid", ambiguous="NaT", nonexistent="shift_forward").isoformat()
                if pd.notna(r.timestamp) else None,
                "typology": typ,
                "severity": self.SEVERITY.get(typ, "medium"),
                "account": r.nameOrig,
                "rule": f"demo.{typ}",
                "transaction_id": r.transaction_id,
                "amount": float(r.amount),
                "nameDest": r.nameDest,
                "evidence": {"transaction_id": r.transaction_id, "amount": float(r.amount), "nameDest": r.nameDest},
            })
        return detections_frame(rows)

    def transaction(self, transaction_id):
        row = self.tx[self.tx["transaction_id"] == transaction_id]
        if row.empty:
            return {}
        return {k: (None if pd.isna(v) else (v.isoformat() if hasattr(v, "isoformat") else v))
                for k, v in row.iloc[0].to_dict().items()}

    def account_transactions(self, iban, limit=300):
        out = self.tx[self.tx["nameOrig"] == iban].assign(direction="enviada", counterparty=lambda d: d["nameDest"])
        inc = self.tx[self.tx["nameDest"] == iban].assign(direction="recibida", counterparty=lambda d: d["nameOrig"])
        both = pd.concat([out, inc]).sort_values("timestamp", ascending=False).head(limit)
        return both[TX_COLUMNS].reset_index(drop=True)

    def neighbours(self, iban, limit=40):
        sub = self.tx[(self.tx["nameOrig"] == iban) | (self.tx["nameDest"] == iban)]
        grouped = sub.groupby(["nameOrig", "nameDest"]).agg(count=("amount", "size"), total_amount=("amount", "sum")).reset_index()
        grouped.columns = EDGE_COLUMNS
        return grouped.sort_values("total_amount", ascending=False).head(limit).reset_index(drop=True)

    def status(self):
        return {
            "Modo": "Demo",
            "Transacciones cargadas": len(self.tx),
            "Cuentas origen": int(self.tx["nameOrig"].nunique()),
            "Origen de las detecciones": "Simuladas desde las etiquetas del dataset",
        }


class LiveSource:
    name = "live"
    label = "En vivo (Kafka + Neo4j)"

    def __init__(self, settings):
        self.settings = settings
        self._driver = None

    # ---- Kafka ----
    def _read_topic(self, topic):
        from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING

        consumer = Consumer({
            "bootstrap.servers": self.settings.bootstrap_servers,
            "group.id": f"aml-gui-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })
        try:
            meta = consumer.list_topics(topic, timeout=5).topics.get(topic)
            if meta is None or meta.error is not None:
                return []
            parts = [TopicPartition(topic, p, OFFSET_BEGINNING) for p in meta.partitions]
            ends = {}
            for tp in parts:
                low, high = consumer.get_watermark_offsets(tp, timeout=5)
                ends[tp.partition] = (low, high)
            consumer.assign([tp for tp in parts if ends[tp.partition][1] > ends[tp.partition][0]])
            pending = {p for p, (lo, hi) in ends.items() if hi > lo}
            messages = []
            idle = 0
            while pending and len(messages) < self.settings.max_messages and idle < 5:
                msg = consumer.poll(1.0)
                if msg is None:
                    idle += 1
                    continue
                if msg.error():
                    continue
                idle = 0
                messages.append(msg.value())
                if msg.offset() >= ends[msg.partition()][1] - 1:
                    pending.discard(msg.partition())
            return messages
        finally:
            consumer.close()

    def detections(self):
        return detections_frame([parse_detection(m) for m in self._read_topic(self.settings.detections_topic)])

    # ---- Neo4j ----
    def _run(self, query, **params):
        from neo4j import GraphDatabase

        if self._driver is None:
            self._driver = GraphDatabase.driver(
                self.settings.neo4j_uri, auth=(self.settings.neo4j_user, self.settings.neo4j_password))
        with self._driver.session() as session:
            return [dict(r) for r in session.run(query, **params)]

    def transaction(self, transaction_id):
        rows = self._run("MATCH (t:Transaction {transaction_id:$id}) RETURN properties(t) AS p", id=transaction_id)
        if not rows:
            return {}
        return {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in rows[0]["p"].items()}

    def account_transactions(self, iban, limit=300):
        rows = self._run(
            """
            CALL {
              MATCH (a:Account {iban:$iban})-[:SENT]->(t:Transaction)-[:TO]->(b:Account)
              RETURN t, 'enviada' AS direction, b.iban AS counterparty
              UNION
              MATCH (b:Account)-[:SENT]->(t:Transaction)-[:TO]->(a:Account {iban:$iban})
              RETURN t, 'recibida' AS direction, b.iban AS counterparty
            }
            RETURN t.transaction_id AS transaction_id, toString(t.timestamp) AS timestamp, direction,
                   counterparty, t.amount AS amount, t.type AS type, t.category AS category
            ORDER BY t.timestamp DESC LIMIT $limit
            """,
            iban=iban, limit=limit)
        frame = pd.DataFrame(rows, columns=TX_COLUMNS)
        frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True, errors="coerce")
        return frame

    def neighbours(self, iban, limit=40):
        rows = self._run(
            """
            MATCH (a:Account)-[r:TRANSFERRED_TO]->(b:Account)
            WHERE a.iban = $iban OR b.iban = $iban
            RETURN a.iban AS src, b.iban AS dst, r.count AS count, r.total_amount AS total_amount
            ORDER BY r.total_amount DESC LIMIT $limit
            """,
            iban=iban, limit=limit)
        return pd.DataFrame(rows, columns=EDGE_COLUMNS)

    def status(self):
        info = {"Modo": "En vivo"}
        try:
            counts = self._run(
                "MATCH (t:Transaction) WITH count(t) AS tx MATCH (a:Account) RETURN tx, count(a) AS accounts")[0]
            info["Transacciones en Neo4j"] = counts["tx"]
            info["Cuentas en Neo4j"] = counts["accounts"]
        except Exception as error:  # noqa: BLE001 - se muestra al usuario en la página de estado
            info["Neo4j"] = f"no disponible ({type(error).__name__})"
        info["Topic de detecciones"] = self.settings.detections_topic
        return info


def build_source(settings):
    return DemoSource(settings) if settings.demo else LiveSource(settings)
