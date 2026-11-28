"""Проверка контрактов на границах, без подключения к БД."""

from decimal import Decimal
import unittest

from app.pipeline import InvalidEvent, validate_event


class ValidationTests(unittest.TestCase):
    def event(self, **overrides):
        return {"event_id": "test-001", "sensor_id": "sensor-a",
                "event_time": "2026-11-28T01:30:00+03:00", "value": 1.25,
                **overrides}

    def test_event_time_crosses_utc_day(self):
        parsed = validate_event(self.event())
        self.assertEqual(parsed["event_time"].isoformat(), "2026-11-27T22:30:00+00:00")
        self.assertEqual(parsed["value"], Decimal("1.25"))

    def test_ambiguous_time_is_rejected(self):
        with self.assertRaises(InvalidEvent):
            validate_event(self.event(event_time="2026-11-28T01:30:00"))

    def test_invalid_numeric_values_are_rejected(self):
        for value in (True, "25", float("nan"), float("inf"), 1.0000001, 1e10):
            with self.subTest(value=value), self.assertRaises(InvalidEvent):
                validate_event(self.event(value=value))

    def test_invalid_shape_and_identifiers_are_rejected(self):
        for payload in ([], {}, self.event(sensor_id="bad sensor"), self.event(extra="field")):
            with self.subTest(payload=payload), self.assertRaises(InvalidEvent):
                validate_event(payload)


if __name__ == "__main__":
    unittest.main()
