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
    "rule", "transaction_id", "amount", "tx_amount", "nameDest", "evidence",
]
CASE_COLUMNS = [
    "case_id", "version", "account", "status", "priority", "risk_score", "typologies", "aml_stages",
    "alert_count", "amount_flagged", "opened_at", "last_activity_at", "summary", "rationale",
    "recommended_action", "alerts",
]
STATEFUL = ("structuring", "layering")
PRIORITY_RANK = {"critical": 3, "high": 2, "medium": 1, "low": 0}
STAGES = {"structuring": "placement", "layering": "layering", "integration": "integration"}
STAGE_LABEL = {"placement": "colocación", "layering": "estratificación", "integration": "integración"}
TYPOLOGY_NAME = {"structuring": "Fraccionamiento", "layering": "Estratificación", "integration": "Integración"}
SEVERITY_BASE = {"high": 60, "medium": 45, "low": 30}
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
    # Importe a mostrar: en las reglas con estado (structuring, layering) el acumulado de la ventana;
    # en integration, el de la operación.
    tx_amount = evidence.get("amount")
    shown = tx_amount
    if payload.get("typology") in STATEFUL and evidence.get("importe_acumulado") is not None:
        shown = evidence["importe_acumulado"]
    return {
        "detection_id": payload.get("detection_id"),
        "detected_at": payload.get("detected_at"),
        "typology": payload.get("typology"),
        "severity": payload.get("severity"),
        "account": payload.get("account"),
        "rule": payload.get("rule"),
        "transaction_id": evidence.get("transaction_id"),
        "amount": shown,
        "tx_amount": tx_amount,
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
    frame["tx_amount"] = pd.to_numeric(frame["tx_amount"], errors="coerce")
    frame = frame.drop_duplicates("detection_id", keep="last")
    return frame.sort_values("detected_at", ascending=False).reset_index(drop=True)


def parse_case(payload):
    """Convierte un evento case.v1 en un diccionario. Devuelve None si no es válido."""
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = json.loads(payload.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None
    if not isinstance(payload, dict) or "case_id" not in payload:
        return None
    return {k: payload.get(k) for k in CASE_COLUMNS}


def cases_frame(rows):
    """DataFrame de casos: conserva la versión más alta de cada caso y ordena por prioridad."""
    frame = pd.DataFrame([r for r in rows if r], columns=CASE_COLUMNS)
    if frame.empty:
        return frame
    frame["version"] = pd.to_numeric(frame["version"], errors="coerce").fillna(0)
    frame = frame.sort_values("version").drop_duplicates("case_id", keep="last")
    for col in ("opened_at", "last_activity_at"):
        frame[col] = pd.to_datetime(frame[col], utc=True, errors="coerce")
    frame["amount_flagged"] = pd.to_numeric(frame["amount_flagged"], errors="coerce")
    frame["rank"] = frame["priority"].map(PRIORITY_RANK).fillna(0)
    frame = frame.sort_values(["rank", "risk_score", "last_activity_at"], ascending=False)
    return frame.drop(columns="rank").reset_index(drop=True)


def priority_for(score):
    return "critical" if score >= 85 else "high" if score >= 60 else "medium" if score >= 40 else "low"


def _eur(value):
    return f"{value:,.2f} €".replace(",", "X").replace(".", ",").replace("X", ".")


def demo_cases(detections, window_days=30):
    """Simula los casos del alert-engine a partir de las detecciones simuladas.

    Aplica la misma regla de correlación y de puntuación que el servicio real
    (README del alert-engine) pero con textos simplificados. Solo para el modo demo.
    """
    if detections.empty:
        return cases_frame([])
    rows = []
    for account, grp in detections.sort_values("detected_at").groupby("account"):
        groups, current = [], []
        for det in grp.itertuples():
            if current and (det.detected_at - current[-1].detected_at).days > window_days:
                groups.append(current)
                current = []
            current.append(det)
        groups.append(current)
        for members in groups:
            typologies = sorted({m.typology for m in members})
            stages = [s for s in ("placement", "layering", "integration") if s in {STAGES.get(t) for t in typologies}]
            base = max(SEVERITY_BASE.get(m.severity, 45) for m in members)
            score = min(100, base + 15 * (len(typologies) - 1) + min(15, 5 * (len(members) - 1)))
            priority = "critical" if len(stages) == 3 else priority_for(score)
            status = "escalated" if len(typologies) > 1 or priority == "critical" else "open"
            total = float(sum(m.amount for m in members))
            first, last = members[0].detected_at, members[-1].detected_at
            stage_text = ", ".join(STAGE_LABEL[s] for s in stages)
            action = ("Escalar a cumplimiento y valorar la comunicación a la UIF." if priority == "critical"
                      else "Revisión prioritaria: contrastar el origen de los fondos y la relación con las contrapartes."
                      if status == "escalated" else "Revisión ordinaria.")
            rows.append({
                "case_id": f"case_{members[0].detection_id}", "version": 1, "account": account,
                "status": status, "priority": priority, "risk_score": score, "typologies": typologies,
                "aml_stages": stages, "alert_count": len(members), "amount_flagged": total,
                "opened_at": first.isoformat(), "last_activity_at": last.isoformat(),
                "summary": f"{stage_text.capitalize()} en la cuenta {account} ({len(members)} alertas)",
                "rationale": [
                    f"La cuenta {account} acumula {len(members)} alertas entre {first:%Y-%m-%d} y {last:%Y-%m-%d}, "
                    f"por un importe señalado de {_eur(total)}.",
                    f"Las alertas cubren {len(stages)} fase(s) del ciclo de blanqueo: {stage_text}.",
                ],
                "recommended_action": action,
                "alerts": [{
                    "alert_id": f"demo_alt_{m.detection_id}", "typology": m.typology, "priority": priority_for(
                        SEVERITY_BASE.get(m.severity, 45)),
                    "occurred_at": m.detected_at.isoformat(), "amount": float(m.amount),
                    "description": f"{TYPOLOGY_NAME.get(m.typology, m.typology)}: "
                                   f"{_eur(m.amount)} {'acumulados' if m.typology in STATEFUL else 'en una operación'} "
                                   f"(última operación hacia {m.nameDest}).",
                } for m in members],
            })
    return cases_frame(rows)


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

    WINDOW_HOURS = {"structuring": 48, "layering": 72}

    def detections(self):
        lab = self.labels[self.labels["isMoneyLaundering"] == 1]
        sel = self.tx.merge(lab[["transaction_id", "laundering_typology"]], on="transaction_id")
        sel = sel.sort_values("timestamp")
        rows = []
        for r in sel.itertuples():
            typ = str(r.laundering_typology).lower()
            evidence = {"transaction_id": r.transaction_id, "amount": float(r.amount), "nameDest": r.nameDest}
            if typ in self.WINDOW_HOURS:
                # Simula el importe acumulado de la ventana, como hace el detector real
                recent = sel[(sel["nameOrig"] == r.nameOrig) & (sel["laundering_typology"].str.lower() == typ)
                             & (sel["timestamp"] <= r.timestamp)
                             & (sel["timestamp"] > r.timestamp - pd.Timedelta(hours=self.WINDOW_HOURS[typ]))]
                evidence["importe_acumulado"] = round(float(recent["amount"].sum()), 2)
            rows.append({
                "detection_id": "demo_" + r.transaction_id,
                "detected_at": r.timestamp.tz_localize("Europe/Madrid", ambiguous="NaT", nonexistent="shift_forward").isoformat()
                if pd.notna(r.timestamp) else None,
                "typology": typ,
                "severity": self.SEVERITY.get(typ, "medium"),
                "account": r.nameOrig,
                "rule": f"demo.{typ}",
                "evidence": evidence,
            })
        return detections_frame([parse_detection(row) for row in rows])

    def cases(self):
        return demo_cases(self.detections())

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

    def cases(self):
        return cases_frame([parse_case(m) for m in self._read_topic(self.settings.cases_topic)])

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
        info["Topic de casos"] = self.settings.cases_topic
        return info


def build_source(settings):
    return DemoSource(settings) if settings.demo else LiveSource(settings)
