"""Correlacion de alertas en casos (tickets de investigacion).

Un caso agrupa las alertas de una misma cuenta mientras se sucedan dentro de la
ventana de correlacion (tiempo del evento). El caso es la unidad de trabajo del
analista y su prioridad recoge lo que una alerta aislada no puede: que la cuenta
haya activado tipologias distintas, es decir, varias fases del ciclo de blanqueo.

Estado: el ultimo caso de cada cuenta. Cada cambio produce una instantanea completa
y versionada del caso, que se publica en el topic `cases` (compactado) y a partir
de la cual se reconstruye el estado al arrancar.
"""
import copy
import hashlib
from datetime import datetime, timedelta

from . import narrative
from .scoring import PRIORITY_RANK, STAGE_LABELS, STAGE_ORDER, priority_for, priority_reason

# Estados que gestiona el motor. Los de cierre (revisado, comunicado, descartado) los
# fijara el analista; un caso en ellos ya no admite alertas nuevas.
ACTIVE_STATUSES = ("open", "escalated")

EXTRA_TYPOLOGY_WEIGHT = 15
EXTRA_ALERT_WEIGHT = 5
EXTRA_ALERT_CAP = 15


def case_id_for(account, first_alert_id):
    return "case_" + hashlib.sha256(f"{account}:{first_alert_id}".encode("utf-8")).hexdigest()[:12]


def _ts(value):
    return datetime.fromisoformat(value)


class CaseBook:
    def __init__(self, window_days):
        self.window = timedelta(days=window_days)
        self.by_account = {}

    def __len__(self):
        return len(self.by_account)

    # ------------------------------------------------------------------ estado

    def restore(self, snapshot):
        """Incorpora una instantanea leida del topic `cases` (la mas reciente por cuenta gana)."""
        account = snapshot.get("account")
        if not account:
            return
        current = self.by_account.get(account)
        if current is None:
            self.by_account[account] = snapshot
        elif current["case_id"] == snapshot["case_id"]:
            if snapshot["version"] >= current["version"]:
                self.by_account[account] = snapshot
        elif (_ts(snapshot["last_activity_at"]), snapshot["opened_at"]) > (
            _ts(current["last_activity_at"]), current["opened_at"]
        ):
            # Caso vigente: el de actividad mas reciente en tiempo del evento, como la correlacion
            self.by_account[account] = snapshot

    # ------------------------------------------------------------- correlacion

    def correlate(self, alert, now):
        """Asigna la alerta a un caso y devuelve la nueva instantanea, o None si ya estaba."""
        account = alert["account"]
        case = self.by_account.get(account)
        if case is not None and alert["alert_id"] in case["alert_ids"]:
            return None

        if case is None or not self._accepts(case, alert):
            case = self._new_case(alert, now)
            self.by_account[account] = case

        alert["case_id"] = case["case_id"]
        case["alert_ids"].append(alert["alert_id"])
        case["alerts"].append({
            "alert_id": alert["alert_id"],
            "detection_id": alert["detection_id"],
            "typology": alert["typology"],
            "aml_stage": alert["aml_stage"],
            "priority": alert["priority"],
            "risk_score": alert["risk_score"],
            "amount": alert["amount"],
            "transaction_id": alert["transaction_id"],
            "occurred_at": alert["occurred_at"],
            "description": narrative.describe_alert(alert),
        })
        case["alerts"].sort(key=lambda entry: _ts(entry["occurred_at"]))
        for factor in alert["risk_factors"]:
            if factor["factor"] != "rule_severity" and factor not in case["risk_factors"]:
                case["risk_factors"].append(factor)
        self._recompute(case, now)
        return copy.deepcopy(case)

    def _accepts(self, case, alert):
        if case["status"] not in ACTIVE_STATUSES:
            return False
        return _ts(alert["occurred_at"]) - _ts(case["last_activity_at"]) <= self.window

    @staticmethod
    def _new_case(alert, now):
        return {
            "case_id": case_id_for(alert["account"], alert["alert_id"]),
            "version": 0,
            "account": alert["account"],
            "status": "open",
            "opened_at": now,
            "updated_at": now,
            "alert_ids": [],
            "alerts": [],
            "risk_factors": [],
        }

    @staticmethod
    def _score_breakdown(alerts, typologies):
        """Componentes de la puntuacion del caso; su suma es la puntuacion (0-100)."""
        top = max(alerts, key=lambda entry: entry["risk_score"])
        extra_typologies = len(typologies) - 1
        extra_alerts = len(alerts) - 1
        items = [{
            "component": "max_alert_score",
            "points": top["risk_score"],
            "detail": f"Puntuación de la alerta más grave ({top['typology']}, {top['alert_id']})",
        }]
        if extra_typologies:
            items.append({
                "component": "extra_typologies",
                "points": EXTRA_TYPOLOGY_WEIGHT * extra_typologies,
                "detail": f"{extra_typologies} tipología(s) adicional(es) × {EXTRA_TYPOLOGY_WEIGHT}",
            })
        if extra_alerts:
            items.append({
                "component": "extra_alerts",
                "points": min(EXTRA_ALERT_CAP, EXTRA_ALERT_WEIGHT * extra_alerts),
                "detail": f"{extra_alerts} alerta(s) adicional(es) × {EXTRA_ALERT_WEIGHT}, "
                          f"máximo {EXTRA_ALERT_CAP}",
            })
        total = sum(item["points"] for item in items)
        if total > 100:
            items.append({"component": "cap", "points": 100 - total, "detail": "Límite de 100 puntos"})
        return items

    @staticmethod
    def _recompute(case, now):
        alerts = case["alerts"]
        stages = {entry["aml_stage"] for entry in alerts}
        typologies = {entry["typology"] for entry in alerts}
        case["typologies"] = sorted(typologies)
        case["aml_stages"] = [s for s in STAGE_ORDER if s in stages] + sorted(stages - set(STAGE_ORDER))
        case["alert_count"] = len(alerts)
        case["amount_flagged"] = round(sum(entry["amount"] for entry in alerts), 2)
        case["first_activity_at"] = alerts[0]["occurred_at"]
        case["last_activity_at"] = max((entry["occurred_at"] for entry in alerts), key=_ts)

        breakdown = CaseBook._score_breakdown(alerts, typologies)
        case["score_breakdown"] = breakdown
        case["risk_score"] = sum(item["points"] for item in breakdown)
        priority = priority_for(case["risk_score"])
        case["priority_reason"] = priority_reason(case["risk_score"])
        if all(stage in stages for stage in STAGE_ORDER):
            priority = "critical"  # ciclo completo de blanqueo sobre la misma cuenta
            case["priority_reason"] = (
                "Las alertas cubren las tres fases del ciclo de blanqueo: prioridad crítica "
                "con independencia de la puntuación."
            )
        case["priority"] = priority

        if case["status"] in ACTIVE_STATUSES:
            escalate = len(typologies) > 1 or PRIORITY_RANK[priority] >= PRIORITY_RANK["critical"]
            case["status"] = "escalated" if escalate else "open"
            if len(typologies) > 1:
                case["status_reason"] = (
                    f"Escalado: la cuenta activa {len(typologies)} tipologías distintas "
                    f"({', '.join(STAGE_LABELS.get(s, s) for s in case['aml_stages'])})."
                )
            elif escalate:
                case["status_reason"] = "Escalado: prioridad crítica."
            else:
                case["status_reason"] = (
                    "Abierto: una sola tipología; se escalaría si la cuenta activara otra distinta."
                )

        case["summary"] = narrative.case_summary(case)
        case["rationale"] = narrative.case_rationale(case)
        case["recommended_action"] = narrative.recommended_action(case)
        case["version"] += 1
        case["updated_at"] = now
