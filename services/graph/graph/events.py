"""Mapping from a transactions.enriched event to the parameters of schema.UPSERT_EVENTS."""
from datetime import datetime
from zoneinfo import ZoneInfo


def _get(mapping, *path):
    for key in path:
        if not isinstance(mapping, dict):
            return None
        mapping = mapping.get(key)
    return mapping


def event_to_row(event, source_tz="Europe/Madrid"):
    enrichment = event.get("enrichment") or {}
    location = enrichment.get("location") or {}
    counterparty = enrichment.get("counterparty") or {}
    risk = enrichment.get("risk_indicators") or {}
    network = enrichment.get("network_metrics") or {}
    device = enrichment.get("device") or {}
    merchant = enrichment.get("merchant")

    source_ts = _get(event, "source", "timestamp")
    if source_ts:
        source_ts = datetime.fromisoformat(source_ts).replace(tzinfo=ZoneInfo(source_tz)).isoformat()

    props = {
        "type": event.get("type"),
        "amount": event.get("amount"),
        "currency": event.get("currency"),
        "category": event.get("category"),
        "oldbalance_orig": event.get("oldbalanceOrg"),
        "newbalance_orig": event.get("newbalanceOrig"),
        "payment_method": enrichment.get("payment_method"),
        "is_cross_border": enrichment.get("is_cross_border"),
        "counterparty_is_eu": counterparty.get("is_eu"),
        "counterparty_is_high_risk": counterparty.get("is_high_risk_third_country"),
        "device_type": device.get("type"),
        "device_os": device.get("os"),
        "ip_address": device.get("ip_address"),
        "amount_vs_average": risk.get("amount_vs_average"),
        "customer_risk_score": risk.get("customer_risk_score"),
        "category_risk": risk.get("category_risk"),
        "risk_score": risk.get("risk_score"),
        "unusual_time": risk.get("unusual_time"),
        "unusual_location": risk.get("unusual_location"),
        "sender_degree": network.get("sender_degree"),
        "sender_clustering": network.get("sender_clustering"),
        "merchant_category": (merchant or {}).get("category"),
        "merchant_risk_level": (merchant or {}).get("risk_level"),
        "merchant_avg_transaction": (merchant or {}).get("avg_transaction"),
        "enriched_at": event.get("enriched_at"),
    }
    country = location.get("country")
    city = location.get("city")
    return {
        "transaction_id": event["transaction_id"],
        "orig": event["nameOrig"],
        "dest": event["nameDest"],
        "timestamp": event["timestamp"],
        "source_timestamp": source_ts or event["timestamp"],
        "orig_country": country,
        "orig_postcode": location.get("postcode"),
        "orig_city": city,
        "orig_region": location.get("region"),
        "orig_city_key": f"{country}|{city}" if country and city else None,
        "dest_country": counterparty.get("country"),
        "dest_is_eu": counterparty.get("is_eu"),
        "dest_is_high_risk": counterparty.get("is_high_risk_third_country"),
        "dest_kind": "merchant" if merchant else "customer",
        "props": {k: v for k, v in props.items() if v is not None},
    }


def alert_to_row(alert):
    """alert.v1 -> parametros de schema.UPSERT_ALERTS (solo propiedades escalares o listas simples)."""
    props = {
        "detection_id": alert.get("detection_id"),
        "typology": alert.get("typology"),
        "aml_stage": alert.get("aml_stage"),
        "rule": alert.get("rule"),
        "severity": alert.get("severity"),
        "risk_score": alert.get("risk_score"),
        "priority": alert.get("priority"),
        "priority_reason": alert.get("priority_reason"),
        "risk_factors": [f.get("factor") for f in alert.get("risk_factors") or []],
        "amount": alert.get("amount"),
        "case_id": alert.get("case_id"),
    }
    return {
        "alert_id": alert["alert_id"],
        "account": alert["account"],
        "transaction_id": alert.get("transaction_id"),
        "case_id": alert.get("case_id"),
        "occurred_at": alert["occurred_at"],
        "created_at": alert["created_at"],
        "props": {k: v for k, v in props.items() if v is not None},
    }


def case_to_row(case):
    """case.v1 -> parametros de schema.UPSERT_CASES.

    La cronologia (`alerts`) y los factores con detalle son listas de mapas, que Neo4j no
    admite como propiedad; quedan en MongoDB. En el grafo el caso enlaza con sus alertas.
    """
    props = {
        "version": case.get("version"),
        "account": case.get("account"),
        "status": case.get("status"),
        "priority": case.get("priority"),
        "risk_score": case.get("risk_score"),
        "alert_count": case.get("alert_count"),
        "typologies": case.get("typologies"),
        "aml_stages": case.get("aml_stages"),
        "amount_flagged": case.get("amount_flagged"),
        "risk_factors": sorted({f.get("factor") for f in case.get("risk_factors") or []}),
        "summary": case.get("summary"),
        "rationale": case.get("rationale"),
        "recommended_action": case.get("recommended_action"),
        "priority_reason": case.get("priority_reason"),
        "status_reason": case.get("status_reason"),
    }
    return {
        "case_id": case["case_id"],
        "version": case["version"],
        "account": case["account"],
        "alert_ids": case.get("alert_ids") or [],
        "opened_at": case["opened_at"],
        "updated_at": case["updated_at"],
        "first_activity_at": case["first_activity_at"],
        "last_activity_at": case["last_activity_at"],
        "props": {k: v for k, v in props.items() if v is not None},
    }
