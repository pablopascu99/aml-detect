import csv
from datetime import datetime, timedelta, timezone


NUMERIC_FIELDS = ("amount", "oldbalanceOrg", "newbalanceOrig")
INTEGER_FIELDS = ("source_row_number",)


def _number(value, cast):
    if value is None or value == "":
        return None
    return cast(value)


def read_transactions(path):
    """Yields one dict per CSV row with typed numeric fields and a parsed `source_timestamp`."""
    with open(path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            record = dict(row)
            record["source_timestamp"] = datetime.fromisoformat(row["timestamp"])
            for field in NUMERIC_FIELDS:
                record[field] = _number(row.get(field), float)
            for field in INTEGER_FIELDS:
                record[field] = _number(row.get(field), int)
            yield record


class ReplaySchedule:
    """Maps each record to the wall-clock instant at which it must be emitted.

    rate:        events are evenly spaced at 1/events_per_second regardless of source timing.
    accelerated: source inter-arrival gaps are preserved and divided by speed_factor.
    The emitted `timestamp` of every event equals its scheduled instant, so downstream
    time windows work against the real clock in both modes.
    """

    def __init__(self, mode, events_per_second, speed_factor, start=None):
        self.mode = mode
        self.interval = timedelta(seconds=1 / events_per_second)
        self.speed_factor = speed_factor
        self.start = start or datetime.now(timezone.utc)
        self._origin = None

    def scheduled_time(self, index, source_timestamp):
        if self.mode == "rate":
            return self.start + self.interval * index
        if self._origin is None:
            self._origin = source_timestamp
        return self.start + (source_timestamp - self._origin) / self.speed_factor


def build_event(record, event_time):
    return {
        "transaction_id": record["transaction_id"],
        "timestamp": event_time.isoformat(timespec="milliseconds"),
        "type": record["type"],
        "amount": record["amount"],
        "category": record["category"],
        "nameOrig": record["nameOrig"],
        "nameDest": record["nameDest"],
        "oldbalanceOrg": record["oldbalanceOrg"],
        "newbalanceOrig": record["newbalanceOrig"],
        "source": {
            "row_number": record["source_row_number"],
            "timestamp": record["source_timestamp"].isoformat(),
        },
    }
