"""Транзакционный inbox, одна потоковая обработка и batch-снимки."""

from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import os
from pathlib import Path
import re

import psycopg
from psycopg.rows import dict_row


class InvalidEvent(ValueError):
    pass


class EventConflict(ValueError):
    pass


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row,
                           connect_timeout=5, options="-c timezone=UTC")


def init_schema():
    with connect() as conn:
        conn.execute(Path(__file__).with_name("schema.sql").read_text())


def validate_event(payload):
    if not isinstance(payload, dict) or set(payload) != {
            "event_id", "sensor_id", "event_time", "value"}:
        raise InvalidEvent("Требуются ровно event_id, sensor_id, event_time, value")
    for key in ("event_id", "sensor_id"):
        if not isinstance(payload[key], str) or not re.fullmatch(
                r"[A-Za-z0-9_-]{1,80}", payload[key]):
            raise InvalidEvent(f"{key}: 1–80 латинских букв, цифр, _ или -")
    try:
        if not isinstance(payload["event_time"], str):
            raise ValueError
        event_time = datetime.fromisoformat(payload["event_time"].replace("Z", "+00:00"))
        if event_time.utcoffset() is None:
            raise ValueError
        event_time = event_time.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        raise InvalidEvent("event_time: ISO 8601 с часовым поясом") from None
    if isinstance(payload["value"], bool) or not isinstance(
            payload["value"], (int, float, Decimal)):
        raise InvalidEvent("value должно быть числом")
    try:
        value = Decimal(str(payload["value"]))
        if (not value.is_finite() or abs(value) > Decimal("1000000000")
                or value != value.quantize(Decimal("0.000001"))):
            raise ValueError
    except (ValueError, InvalidOperation):
        raise InvalidEvent("value: конечное число от -1e9 до 1e9, до 6 знаков после точки") from None
    return {"event_id": payload["event_id"], "sensor_id": payload["sensor_id"],
            "event_time": event_time, "value": value}


def ingest(payload):
    event = validate_event(payload)
    # Контекст завершает COMMIT до возврата результата HTTP-обработчику.
    with connect() as conn:
        inserted = conn.execute(
            """INSERT INTO events (event_id, sensor_id, event_time, value)
               VALUES (%(event_id)s, %(sensor_id)s, %(event_time)s, %(value)s)
               ON CONFLICT (event_id) DO NOTHING RETURNING event_id""", event
        ).fetchone()
        if inserted:
            result = "accepted"
        else:
            existing = conn.execute(
                "SELECT sensor_id, event_time, value FROM events WHERE event_id=%s",
                (event["event_id"],)).fetchone()
            if any(existing[key] != event[key]
                   for key in ("sensor_id", "event_time", "value")):
                raise EventConflict("event_id уже существует с другим содержимым")
            result = "duplicate"
    return result


def process_batch(conn, limit=1000):
    """Вызывается внутри транзакции; ошибка откатывает и витрину, и отметки."""
    rows = conn.execute(
        """SELECT event_id, sensor_id, event_time, value FROM events
           WHERE processed_at IS NULL ORDER BY received_at, event_id
           LIMIT %s FOR UPDATE SKIP LOCKED""", (limit,)).fetchall()
    groups = defaultdict(list)
    for row in rows:
        groups[(row["event_time"].astimezone(timezone.utc).date(),
                row["sensor_id"])].append(row["value"])
    # Единый порядок блокировок агрегатов при нескольких обработчиках.
    for (day, sensor), values in sorted(groups.items()):
        conn.execute(
            """INSERT INTO live_metrics
                   (event_date,sensor_id,event_count,total,min_value,max_value)
               VALUES (%s,%s,%s,%s,%s,%s)
               ON CONFLICT (event_date,sensor_id) DO UPDATE SET
                   event_count=live_metrics.event_count+EXCLUDED.event_count,
                   total=live_metrics.total+EXCLUDED.total,
                   min_value=LEAST(live_metrics.min_value,EXCLUDED.min_value),
                   max_value=GREATEST(live_metrics.max_value,EXCLUDED.max_value),
                   updated_at=clock_timestamp()""",
            (day, sensor, len(values), sum(values), min(values), max(values)))
    if rows:
        conn.execute("UPDATE events SET processed_at=clock_timestamp() WHERE event_id=ANY(%s)",
                     ([row["event_id"] for row in rows],))
    return len(rows)


def refresh_reports(conn):
    """Один SQL statement даёт согласованный снимок всех агрегатов."""
    return conn.execute(
        """INSERT INTO daily_reports
               (event_date,sensor_id,event_count,total,min_value,max_value)
           SELECT event_date,sensor_id,event_count,total,min_value,max_value
           FROM live_metrics
           ON CONFLICT (event_date,sensor_id) DO UPDATE SET
               event_count=EXCLUDED.event_count, total=EXCLUDED.total,
               min_value=EXCLUDED.min_value, max_value=EXCLUDED.max_value,
               revision=daily_reports.revision+1, refreshed_at=clock_timestamp()
           WHERE (daily_reports.event_count,daily_reports.total,
                  daily_reports.min_value,daily_reports.max_value)
             IS DISTINCT FROM
                 (EXCLUDED.event_count,EXCLUDED.total,
                  EXCLUDED.min_value,EXCLUDED.max_value)""").rowcount


def read_metrics(reports=False):
    table = "daily_reports" if reports else "live_metrics"
    with connect() as conn:
        # table выбирается только из двух констант, пользователь его не задаёт.
        return conn.execute(
            f"SELECT *, total / event_count AS average FROM {table} "
            "ORDER BY event_date, sensor_id").fetchall()


def read_status():
    with connect() as conn:
        return conn.execute(
            """SELECT count(*) AS raw_count,
                      count(*) FILTER (WHERE processed_at IS NULL) AS pending_count,
                      count(*) FILTER (WHERE processed_at IS NOT NULL) AS processed_count
               FROM events""").fetchone()
