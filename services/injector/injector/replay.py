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


def last_source_timestamp(path):
    """Timestamp of the last row; files are chronologically sorted so this is the max."""
    with open(path, "rb") as handle:
        header = handle.readline().decode("utf-8").strip().split(",")
        handle.seek(0, 2)
        size = handle.tell()
        handle.seek(max(0, size - 4096))
        last = [line for line in handle.read().decode("utf-8").splitlines() if line.strip()][-1]
    row = dict(zip(header, next(csv.reader([last]))))
    return datetime.fromisoformat(row["timestamp"])


def shift_years(moment, years):
    try:
        return moment.replace(year=moment.year + years)
    except ValueError:  # 29 Feb onto a non-leap year
        return moment.replace(year=moment.year + years, day=28)


def resolve_time_shift_years(requested, data_file, now):
    """'auto' picks the smallest shift (>=1 year) that puts the end of the file in the future."""
    if requested != "auto":
        return int(requested)
    end = last_source_timestamp(data_file).replace(tzinfo=now.tzinfo)
    years = 1
    while shift_years(end, years) <= now:
        years += 1
    return years


class ReplaySchedule:
    """Maps each record to the wall-clock instant at which it must be emitted.

    rate:        events are evenly spaced at 1/events_per_second regardless of source timing.
    accelerated: source inter-arrival gaps are preserved and divided by speed_factor.
    realtime:    source timestamps are shifted by whole years (+ optional days) onto the current
                 calendar and emitted exactly when the clock reaches them (1x speed).
    The emitted `timestamp` of every event equals its scheduled instant, so downstream
    time windows work against the real clock in all modes.
    """

    def __init__(self, mode, events_per_second, speed_factor, start=None,
                 time_shift_years=1, time_shift_days=0, source_tz=timezone.utc):
        self.mode = mode
        self.interval = timedelta(seconds=1 / events_per_second)
        self.speed_factor = speed_factor
        self.start = start or datetime.now(timezone.utc)
        self.time_shift_years = time_shift_years
        self.time_shift_days = timedelta(days=time_shift_days)
        self.source_tz = source_tz
        self._origin = None

    def scheduled_time(self, index, source_timestamp):
        if self.mode == "rate":
            return self.start + self.interval * index
        if self.mode == "realtime":
            shifted = shift_years(source_timestamp, self.time_shift_years) + self.time_shift_days
            return shifted.replace(tzinfo=self.source_tz)
        if self._origin is None:
            self._origin = source_timestamp
        return self.start + (source_timestamp - self._origin) / self.speed_factor


def build_event(record, event_time):
    return {
        "transaction_id": record["transaction_id"],
        "timestamp": event_time.isoformat(timespec="milliseconds"),
        "type": record["type"],
        "amount": record["amount"],
        "currency": record.get("currency") or "EUR",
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
