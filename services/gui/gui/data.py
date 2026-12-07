"""Capa de datos de la interfaz.

Dos orígenes con la misma interfaz:
- LiveSource: detecciones, alertas, casos y transacciones desde MongoDB (el registro que
  escribe el persister) y la red de transferencias desde Neo4j. Es el sistema real.
- DemoSource: lee samples/ y simula detecciones, alertas y casos a partir de las etiquetas
  del dataset. Solo sirve para ver la interfaz sin levantar el stack.

Las etiquetas del dataset (load_labels) se usan únicamente en la página de evaluación;
nunca intervienen en la detección.
"""
import json
from pathlib import Path

import pandas as pd

from . import explain

DETECTION_COLUMNS = [
    "detection_id", "detected_at", "typology", "severity", "account",
    "rule", "transaction_id", "amount", "tx_amount", "nameDest", "evidence", "context",
]
ALERT_COLUMNS = [
    "alert_id", "detection_id", "case_id", "account", "typology", "aml_stage", "rule", "severity",
    "risk_score", "priority", "priority_reason", "risk_factors", "amount", "transaction_id",
    "occurred_at", "created_at", "evidence", "context",
]
CASE_COLUMNS = [
    "case_id", "version", "account", "status", "status_reason", "priority", "priority_reason", "risk_score",
    "score_breakdown", "typologies", "aml_stages", "alert_count", "amount_flagged", "opened_at",
    "first_activity_at", "last_activity_at", "summary", "rationale", "recommended_action", "alert_ids", "alerts",
]
OPERATION_COLUMNS = [
    "transaction_id", "timestamp", "source_timestamp", "type", "amount", "nameOrig", "nameDest",
    "counterparty_country", "counterparty_is_high_risk", "is_cross_border", "merchant_category",
]
STATEFUL = ("structuring", "layering")
EDGE_COLUMNS = ["src", "dst", "count", "total_amount"]
TX_COLUMNS = ["transaction_id", "timestamp", "direction", "counterparty", "amount", "type", "category"]


# ------------------------------------------------------------------ normalización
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
    # Importe a mostrar: en las reglas con estado el acumulado de la ventana; en integration, el de la operación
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
        "nameDest": evidence.get("nameDest") or (payload.get("context") or {}).get("nameDest"),
        "evidence": evidence,
        "context": payload.get("context") or {},
    }


def detections_frame(rows):
    """DataFrame de detecciones, sin duplicados por detection_id, de la más reciente a la más antigua."""
    frame = pd.DataFrame([r for r in rows if r], columns=DETECTION_COLUMNS)
    if frame.empty:
        return frame
    frame["detected_at"] = pd.to_datetime(frame["detected_at"], utc=True, errors="coerce")
    frame["amount"] = pd.to_numeric(frame["amount"], errors="coerce")
    frame["tx_amount"] = pd.to_numeric(frame["tx_amount"], errors="coerce")
    frame = frame.drop_duplicates("detection_id", keep="last")
    return frame.sort_values("detected_at", ascending=False).reset_index(drop=True)


def alerts_frame(rows):
    frame = pd.DataFrame([r for r in rows if r], columns=ALERT_COLUMNS)
    if frame.empty:
        return frame
    for col in ("occurred_at", "created_at"):
        frame[col] = pd.to_datetime(frame[col], utc=True, errors="coerce")
    frame["amount"] = pd.to_numeric(frame["amount"], errors="coerce")
    frame["risk_score"] = pd.to_numeric(frame["risk_score"], errors="coerce").fillna(0).astype(int)
    frame = frame.drop_duplicates("alert_id", keep="last")
    return frame.sort_values("occurred_at", ascending=False).reset_index(drop=True)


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
    for col in ("opened_at", "first_activity_at", "last_activity_at"):
        frame[col] = pd.to_datetime(frame[col], utc=True, errors="coerce")
    frame["amount_flagged"] = pd.to_numeric(frame["amount_flagged"], errors="coerce")
    frame["risk_score"] = pd.to_numeric(frame["risk_score"], errors="coerce").fillna(0).astype(int)
    frame["rank"] = frame["priority"].map(explain.PRIORITY_RANK).fillna(0)
    frame = frame.sort_values(["rank", "risk_score", "last_activity_at"], ascending=False)
    return frame.drop(columns="rank").reset_index(drop=True)


def _iso(value):
    return value.isoformat() if hasattr(value, "isoformat") else value


def _flatten_transaction(doc):
    """Documento transaction.enriched.v1 -> fila de OPERATION_COLUMNS."""
    enrichment = doc.get("enrichment") or {}
    counterparty = enrichment.get("counterparty") or {}
    merchant = enrichment.get("merchant") or {}
    return {
        "transaction_id": doc.get("transaction_id") or doc.get("_id"),
        "timestamp": _iso(doc.get("timestamp")),
        "source_timestamp": (doc.get("source") or {}).get("timestamp"),
        "type": doc.get("type"),
        "amount": doc.get("amount"),
        "nameOrig": doc.get("nameOrig"),
        "nameDest": doc.get("nameDest"),
        "counterparty_country": counterparty.get("country"),
        "counterparty_is_high_risk": counterparty.get("is_high_risk_third_country"),
        "is_cross_border": enrichment.get("is_cross_border"),
        "merchant_category": merchant.get("category"),
    }


def operations_frame(rows, order=None):
    frame = pd.DataFrame(rows, columns=OPERATION_COLUMNS)
    if frame.empty:
        return frame
    frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True, errors="coerce")
    frame["amount"] = pd.to_numeric(frame["amount"], errors="coerce")
    if order:
        frame["_o"] = frame["transaction_id"].map({t: i for i, t in enumerate(order)})
        frame = frame.sort_values("_o").drop(columns="_o")
    return frame.reset_index(drop=True)


# ------------------------------------------------------------------ etiquetas (evaluación)
def load_labels(samples_dir):
    """Etiquetas de todos los recortes de samples/, con la cuenta de origen de cada operación.

    Devuelve un DataFrame (transaction_id, nameOrig, laundering, typology) sin duplicados.
    """
    frames = []
    for folder in sorted(Path(samples_dir).glob("*")):
        labels, txs = folder / "labels.csv", folder / "transactions.csv"
        if not labels.exists() or not txs.exists():
            continue
        lab = pd.read_csv(labels, usecols=["transaction_id", "isMoneyLaundering", "laundering_typology"])
        tx = pd.read_csv(txs, usecols=["transaction_id", "nameOrig"])
        frames.append(lab.merge(tx, on="transaction_id"))
    if not frames:
        return pd.DataFrame(columns=["transaction_id", "nameOrig", "laundering", "typology"])
    out = pd.concat(frames).drop_duplicates("transaction_id")
    out = out.rename(columns={"isMoneyLaundering": "laundering", "laundering_typology": "typology"})
    out["laundering"] = out["laundering"].astype(int) == 1
    out["typology"] = out["typology"].str.lower()
    return out.reset_index(drop=True)


# ------------------------------------------------------------------ modo demo
def demo_cases(alerts, window_days=explain.CASE_WINDOW_DAYS):
    """Simula los casos del alert-engine aplicando sus mismas reglas de correlación y puntuación."""
    if alerts.empty:
        return cases_frame([])
    rows = []
    for account, grp in alerts.sort_values("occurred_at").groupby("account"):
        groups, current = [], []
        for alert in grp.to_dict("records"):
            if current and (alert["occurred_at"] - current[-1]["occurred_at"]).days > window_days:
                groups.append(current)
                current = []
            current.append(alert)
        groups.append(current)
        for members in groups:
            rows.append(_demo_case(account, members))
    return cases_frame(rows)


def _demo_case(account, members):
    typologies = sorted({m["typology"] for m in members})
    stages = [s for s in explain.STAGE_ORDER if s in {explain.STAGES.get(t) for t in typologies}]
    breakdown = explain.case_breakdown(members)
    score = sum(i["points"] for i in breakdown)
    priority, reason = explain.priority_for(score), explain.priority_reason(score)
    if len(stages) == 3:
        priority = "critical"
        reason = "Las alertas cubren las tres fases del ciclo de blanqueo: prioridad crítica con independencia de la puntuación."
    escalated = len(typologies) > 1 or priority == "critical"
    status_reason = (f"Escalado: la cuenta activa {len(typologies)} tipologías distintas." if len(typologies) > 1
                     else "Escalado: prioridad crítica." if escalated
                     else "Abierto: una sola tipología; se escalaría si la cuenta activara otra distinta.")
    total = float(sum(m["amount"] for m in members))
    first, last = members[0]["occurred_at"], members[-1]["occurred_at"]
    stage_text = ", ".join(explain.STAGE_LABEL[s].lower() for s in stages)
    case_id = f"case_{members[0]['detection_id']}"
    return {
        "case_id": case_id, "version": len(members), "account": account,
        "status": "escalated" if escalated else "open", "status_reason": status_reason,
        "priority": priority, "priority_reason": reason, "risk_score": score, "score_breakdown": breakdown,
        "typologies": typologies, "aml_stages": stages, "alert_count": len(members), "amount_flagged": total,
        "opened_at": first.isoformat(), "first_activity_at": first.isoformat(), "last_activity_at": last.isoformat(),
        "summary": f"{stage_text.capitalize()} en la cuenta {account} ({len(members)} alertas)",
        "rationale": [f"La cuenta {account} acumula {len(members)} alertas entre {first:%Y-%m-%d} y {last:%Y-%m-%d}."],
        "recommended_action": ("Escalar al responsable de cumplimiento y valorar la comunicación a la UIF."
                               if priority == "critical" else
                               "Revisión prioritaria: contrastar el origen de los fondos y la relación con las contrapartes."
                               if escalated else "Revisión ordinaria por el analista."),
        "alert_ids": [m["alert_id"] for m in members],
        "alerts": [{"alert_id": m["alert_id"], "detection_id": m["detection_id"], "typology": m["typology"],
                    "aml_stage": m["aml_stage"], "priority": m["priority"], "risk_score": m["risk_score"],
                    "amount": m["amount"], "transaction_id": m["transaction_id"],
                    "occurred_at": m["occurred_at"].isoformat(),
                    "description": explain.explain_detection(m["typology"], m["evidence"])[0]} for m in members],
    }


class DemoSource:
    name = "demo"
    label = "Demo (datos de samples/)"

    SEVERITY = {"integration": "high", "layering": "medium", "structuring": "medium"}
    RULE = {"integration": "integration.v2", "layering": "layering.v1", "structuring": "structuring.v1"}
    WINDOW_HOURS = {"structuring": 48, "layering": 72}

    def __init__(self, settings):
        base = settings.samples_dir / settings.demo_sample
        tx = pd.read_csv(base / "transactions.csv")
        enr = pd.read_csv(base / "enrichment.csv")
        self.labels = pd.read_csv(base / "labels.csv")
        self.tx = tx.merge(enr, on="transaction_id", how="left")
        self.tx["timestamp"] = pd.to_datetime(self.tx["timestamp"]).dt.tz_localize(
            "Europe/Madrid", ambiguous="NaT", nonexistent="shift_forward")
        self._detections = None

    def detections(self):
        if self._detections is not None:
            return self._detections
        lab = self.labels[self.labels["isMoneyLaundering"] == 1]
        sel = self.tx.merge(lab[["transaction_id", "laundering_typology"]], on="transaction_id").sort_values("timestamp")
        sel["typ"] = sel["laundering_typology"].str.lower()
        rows = []
        for r in sel.itertuples():
            typ = r.typ
            evidence = {"transaction_id": r.transaction_id, "amount": round(float(r.amount), 2), "nameDest": r.nameDest}
            if typ in self.WINDOW_HOURS:
                # Simula la ventana del detector con las operaciones etiquetadas de la misma tipología
                recent = sel[(sel["nameOrig"] == r.nameOrig) & (sel["typ"] == typ) & (sel["timestamp"] <= r.timestamp)
                             & (sel["timestamp"] > r.timestamp - pd.Timedelta(hours=self.WINDOW_HOURS[typ]))]
                evidence.update({
                    "importe_acumulado": round(float(recent["amount"].sum()), 2),
                    "transferencias": len(recent),
                    "ventana_horas": self.WINDOW_HOURS[typ],
                    "operaciones": list(recent["transaction_id"]),
                    "tipo_operacion": "SEPA_CT",
                })
                if typ == "layering":
                    evidence.update({"destinos_distintos": int(recent["nameDest"].nunique()), "suelo_importe": 1000,
                                     "destinos_minimos": 3, "transferencias_minimas": 3})
                else:
                    evidence.update({"threshold": 10000, "minimo_acumulado": 10000, "transferencias_minimas": 2})
            else:
                evidence.update({"merchant_category": getattr(r, "merchant_category", None),
                                 "merchant_risk_level": getattr(r, "merchant_risk_level", None), "threshold": 10000})
            rows.append({
                "detection_id": "demo_" + r.transaction_id,
                "detected_at": r.timestamp.isoformat() if pd.notna(r.timestamp) else None,
                "typology": typ, "severity": self.SEVERITY.get(typ, "medium"), "account": r.nameOrig,
                "rule": self.RULE.get(typ, f"demo.{typ}"), "evidence": evidence,
                "context": {"transaction_timestamp": r.timestamp.isoformat() if pd.notna(r.timestamp) else None,
                            "nameDest": r.nameDest, "counterparty_country": r.counterparty_country,
                            "counterparty_is_high_risk": bool(r.counterparty_is_high_risk) if pd.notna(r.counterparty_is_high_risk) else False},
            })
        self._detections = detections_frame([parse_detection(row) for row in rows])
        return self._detections

    def alerts(self):
        rows = []
        for d in self.detections().to_dict("records"):
            factors = explain.alert_factors(d["severity"], d["rule"], d["context"])
            score = min(100, sum(f["weight"] for f in factors))
            rows.append({
                "alert_id": "demo_alt_" + d["detection_id"], "detection_id": d["detection_id"], "case_id": None,
                "account": d["account"], "typology": d["typology"], "aml_stage": explain.STAGES.get(d["typology"]),
                "rule": d["rule"], "severity": d["severity"], "risk_score": score,
                "priority": explain.priority_for(score), "priority_reason": explain.priority_reason(score),
                "risk_factors": factors, "amount": d["amount"], "transaction_id": d["transaction_id"],
                "occurred_at": d["detected_at"], "created_at": d["detected_at"],
                "evidence": d["evidence"], "context": d["context"],
            })
        alerts = alerts_frame(rows)
        cases = demo_cases(alerts)
        owner = {a: c["case_id"] for c in cases.to_dict("records") for a in c["alert_ids"]}
        alerts["case_id"] = alerts["alert_id"].map(owner)
        return alerts

    def cases(self):
        return demo_cases(alerts_frame(self.alerts().to_dict("records")))

    def operations(self, ids):
        rows = self.tx[self.tx["transaction_id"].isin(ids or [])]
        out = [{
            "transaction_id": r.transaction_id, "timestamp": r.timestamp, "source_timestamp": None, "type": r.type,
            "amount": r.amount, "nameOrig": r.nameOrig, "nameDest": r.nameDest,
            "counterparty_country": r.counterparty_country, "counterparty_is_high_risk": r.counterparty_is_high_risk,
            "is_cross_border": r.is_cross_border,
            "merchant_category": r.merchant_category if pd.notna(r.merchant_category) else None,
        } for r in rows.itertuples()]
        return operations_frame(out, order=list(ids or []))

    def provenance(self, collection, key):
        return {}

    def ingested(self, ids):
        return set(self.tx["transaction_id"]) & set(ids)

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

    def case_network(self, iban, destinations, limit=40):
        first = self.neighbours(iban, limit)
        sub = self.tx[self.tx["nameOrig"].isin(destinations or [])]
        second = sub.groupby(["nameOrig", "nameDest"]).agg(count=("amount", "size"), total_amount=("amount", "sum")).reset_index()
        second.columns = EDGE_COLUMNS
        second = second.sort_values("total_amount", ascending=False).head(limit)
        return pd.concat([first, second]).drop_duplicates(["src", "dst"]).reset_index(drop=True)

    def status(self):
        return {
            "Modo": "Demo",
            "Transacciones cargadas": len(self.tx),
            "Cuentas origen": int(self.tx["nameOrig"].nunique()),
            "Origen de las detecciones": "Simuladas desde las etiquetas del dataset",
        }


# ------------------------------------------------------------------ sistema real
class LiveSource:
    name = "live"
    label = "En vivo (MongoDB + Neo4j)"

    def __init__(self, settings):
        self.settings = settings
        self._driver = None
        self._mongo = None

    # ---- MongoDB ----
    @property
    def db(self):
        if self._mongo is None:
            from pymongo import MongoClient

            self._mongo = MongoClient(self.settings.mongo_uri, serverSelectionTimeoutMS=5000, tz_aware=True)
        return self._mongo[self.settings.mongo_db]

    def detections(self):
        return detections_frame([parse_detection(d) for d in self.db.detections.find({}, {"_meta": 0})])

    def alerts(self):
        return alerts_frame([{k: d.get(k) for k in ALERT_COLUMNS} for d in self.db.alerts.find({}, {"_meta": 0})])

    def cases(self):
        return cases_frame([parse_case(d) for d in self.db.cases.find({}, {"_meta": 0})])

    def operations(self, ids):
        ids = list(ids or [])
        docs = self.db.transactions.find({"_id": {"$in": ids}}, {"_meta": 0})
        return operations_frame([_flatten_transaction(d) for d in docs], order=ids)

    def provenance(self, collection, key):
        doc = self.db[collection].find_one({"_id": key}, {"_meta": 1})
        return (doc or {}).get("_meta") or {}

    def ingested(self, ids):
        return {d["_id"] for d in self.db.transactions.find({"_id": {"$in": list(ids)}}, {"_id": 1})}

    # ---- Neo4j ----
    def _run(self, query, **params):
        from neo4j import GraphDatabase

        if self._driver is None:
            self._driver = GraphDatabase.driver(
                self.settings.neo4j_uri, auth=(self.settings.neo4j_user, self.settings.neo4j_password))
        with self._driver.session() as session:
            return [dict(r) for r in session.run(query, **params)]

    def account_transactions(self, iban, limit=300):
        rows = self._run(
            """
            CALL () {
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

    def case_network(self, iban, destinations, limit=40):
        """Vecinos directos de la cuenta y, desde los destinos señalados, el salto siguiente."""
        first = self.neighbours(iban, limit)
        rows = self._run(
            """
            MATCH (b:Account)-[r:TRANSFERRED_TO]->(c:Account)
            WHERE b.iban IN $destinations AND c.iban <> $iban
            RETURN b.iban AS src, c.iban AS dst, r.count AS count, r.total_amount AS total_amount
            ORDER BY r.total_amount DESC LIMIT $limit
            """,
            iban=iban, destinations=list(destinations or []), limit=limit)
        second = pd.DataFrame(rows, columns=EDGE_COLUMNS)
        return pd.concat([first, second]).drop_duplicates(["src", "dst"]).reset_index(drop=True)

    def status(self):
        info = {"Modo": "En vivo"}
        try:
            for name in ("transactions", "detections", "alerts", "cases"):
                info[f"MongoDB · {name}"] = self.db[name].estimated_document_count()
        except Exception as error:  # noqa: BLE001 - se muestra al usuario en la página de estado
            info["MongoDB"] = f"no disponible ({type(error).__name__})"
        try:
            counts = self._run(
                "MATCH (t:Transaction) WITH count(t) AS tx MATCH (a:Account) RETURN tx, count(a) AS accounts")[0]
            info["Neo4j · transacciones"] = counts["tx"]
            info["Neo4j · cuentas"] = counts["accounts"]
        except Exception as error:  # noqa: BLE001
            info["Neo4j"] = f"no disponible ({type(error).__name__})"
        return info


def build_source(settings):
    return DemoSource(settings) if settings.demo else LiveSource(settings)
