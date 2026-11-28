"""Повторяемый HTTP-сценарий без очистки существующей базы данных.

Запуск в compose: docker compose exec app python -m app.demo
Запуск с хоста: python3 -m app.demo --url http://127.0.0.1:8000
"""

import argparse
from decimal import Decimal
import json
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen


EVENTS = [
    ("demo-001", "demo-a", "2026-11-28T10:00:00Z", 20),
    ("demo-002", "demo-a", "2026-11-28T09:00:00Z", 22),
    ("demo-003", "demo-b", "2026-11-28T10:10:00Z", 30),
    ("demo-004", "demo-b", "2026-11-28T09:10:00Z", 32),
    ("demo-005", "demo-a", "2026-11-27T23:55:00Z", 18),
    ("demo-006", "demo-b", "2026-11-27T23:59:00Z", 28),
    ("demo-007", "demo-b", "2026-11-27T23:50:00Z", 26),
    ("demo-008", "demo-a", "2026-11-27T23:40:00Z", 16),
]
EXPECTED = {
    ("2026-11-27", "demo-a"): (2, "34", "16", "18", "17"),
    ("2026-11-27", "demo-b"): (2, "54", "26", "28", "27"),
    ("2026-11-28", "demo-a"): (2, "42", "20", "22", "21"),
    ("2026-11-28", "demo-b"): (2, "62", "30", "32", "31"),
}


def event_payload(event):
    return dict(zip(("event_id", "sensor_id", "event_time", "value"), event))


def call(base, path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    request = Request(base + path, data=data,
                      headers={"Content-Type": "application/json"})
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.load(exc)


def demo_rows(rows):
    return [row for row in rows if row["sensor_id"] in {"demo-a", "demo-b"}]


def wait_for(base, path, predicate, timeout=40):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, last = call(base, path)
        if status == 200 and predicate(last):
            return last
        time.sleep(0.2)
    raise AssertionError(f"Timed out waiting for {path}: {last}")


def normalized(rows):
    return {(row["event_date"], row["sensor_id"]): (
        row["event_count"], Decimal(row["total"]), Decimal(row["min_value"]),
        Decimal(row["max_value"]), Decimal(row["average"])) for row in demo_rows(rows)}


def expected_values():
    return {key: (value[0], *(Decimal(item) for item in value[1:]))
            for key, value in EXPECTED.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    base = args.url.rstrip("/")
    wait_for(base, "/health", lambda body: body["status"] == "ok")
    accepted = duplicate = 0
    for event in EVENTS[:7]:
        status, body = call(base, "/events", event_payload(event))
        assert status in (200, 201), (status, body)
        accepted += status == 201
        duplicate += status == 200
    # Тот же instant записан с другим часовым поясом: тоже дубль.
    replay = event_payload(EVENTS[1])
    replay["event_time"] = "2026-11-28T12:00:00+03:00"
    status, body = call(base, "/events", replay)
    assert status == 200 and body["status"] == "duplicate", (status, body)
    duplicate += 1

    initial_reports = wait_for(base, "/reports", lambda rows: (
        len(demo_rows(rows)) == 4
        and sum(row["event_count"] for row in demo_rows(rows)) in (7, 8)))
    previous = next(row for row in initial_reports
                    if row["event_date"] == "2026-11-27" and row["sensor_id"] == "demo-a")
    first_run = previous["event_count"] == 1
    print("До позднего события:", json.dumps(previous, ensure_ascii=False))

    for _ in range(2):
        status, body = call(base, "/events", event_payload(EVENTS[7]))
        assert status in (200, 201), (status, body)
        accepted += status == 201
        duplicate += status == 200
    metrics = wait_for(base, "/metrics", lambda rows: normalized(rows) == expected_values())
    reports = wait_for(base, "/reports", lambda rows: normalized(rows) == expected_values())
    corrected = next(row for row in reports
                     if row["event_date"] == "2026-11-27" and row["sensor_id"] == "demo-a")
    if first_run:
        assert corrected["revision"] == previous["revision"] + 1
        print("Позднее событие исправило предыдущие сутки; revision:",
              previous["revision"], "->", corrected["revision"])
    else:
        assert corrected["revision"] == previous["revision"]
        print("Повторный запуск: 8 событий уже были в БД, агрегаты и revision не изменились.")

    conflict = event_payload(EVENTS[0])
    conflict["value"] = 999
    status, body = call(base, "/events", conflict)
    assert status == 409, (status, body)
    invalid = event_payload(EVENTS[0])
    invalid["event_id"] = "demo-invalid"
    invalid["value"] = True
    status, body = call(base, "/events", invalid)
    assert status == 400, (status, body)
    assert normalized(call(base, "/metrics")[1]) == expected_values()

    print(f"Корректных POST=10: accepted={accepted}, duplicate={duplicate}.")
    print("Отклонено: конфликт event_id -> 409; boolean вместо числа -> 400.")
    print("Итог: 8 уникальных событий, 4 суточных агрегата; сумма значений=192.")
    print("event_date  sensor   count total min max average")
    for row in demo_rows(metrics):
        print(row["event_date"], row["sensor_id"], row["event_count"],
              row["total"], row["min_value"], row["max_value"], row["average"])
    print("PASS: out-of-order, event-time UTC, duplicate, late correction, conflict, validation.")


if __name__ == "__main__":
    main()
