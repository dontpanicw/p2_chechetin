"""Интеграционные проверки в отдельной временной schema PostgreSQL.

DATABASE_URL берётся из окружения compose. Данные учебного стенда не меняются.
"""

from datetime import datetime, timezone
from decimal import Decimal
import os
from pathlib import Path
import unittest
import uuid

from psycopg import sql

from app.pipeline import connect, process_batch, refresh_reports


@unittest.skipUnless(os.getenv("DATABASE_URL"), "Требуется DATABASE_URL (запустите через compose exec)")
class TransactionTests(unittest.TestCase):
    def setUp(self):
        self.conn = connect()
        self.conn.autocommit = True
        self.schema = "test_" + uuid.uuid4().hex
        self.conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema)))
        self.conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema)))
        self.conn.execute((Path(__file__).parents[1] / "app" / "schema.sql").read_text())
        self.conn.autocommit = False

    def tearDown(self):
        self.conn.rollback()
        self.conn.autocommit = True
        self.conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))
        self.conn.close()

    def insert(self, event_id, value):
        self.conn.execute(
            "INSERT INTO events(event_id,sensor_id,event_time,value) VALUES(%s,%s,%s,%s)",
            (event_id, "sensor-a", datetime(2026, 11, 27, 22, tzinfo=timezone.utc), value))

    def test_failure_rolls_back_both_aggregate_and_processed_mark(self):
        with self.conn.transaction():
            self.insert("evt-1", Decimal("18"))
        with self.assertRaisesRegex(RuntimeError, "simulated failure"):
            with self.conn.transaction():
                self.assertEqual(process_batch(self.conn), 1)
                raise RuntimeError("simulated failure before commit")
        with self.conn.transaction():
            self.assertEqual(self.conn.execute("SELECT count(*) AS n FROM live_metrics").fetchone()["n"], 0)
            self.assertIsNone(self.conn.execute("SELECT processed_at FROM events").fetchone()["processed_at"])
            self.assertEqual(process_batch(self.conn), 1)
        with self.conn.transaction():
            self.assertEqual(process_batch(self.conn), 0)
            row = self.conn.execute("SELECT event_count,total FROM live_metrics").fetchone()
            self.assertEqual((row["event_count"], row["total"]), (1, Decimal("18")))

    def test_late_event_corrects_snapshot_and_noop_preserves_revision(self):
        with self.conn.transaction():
            self.insert("evt-1", Decimal("18"))
            process_batch(self.conn)
            self.assertEqual(refresh_reports(self.conn), 1)
        with self.conn.transaction():
            self.insert("late-2", Decimal("16"))
            process_batch(self.conn)
            self.assertEqual(refresh_reports(self.conn), 1)
        with self.conn.transaction():
            self.assertEqual(refresh_reports(self.conn), 0)
            row = self.conn.execute("SELECT event_count,total,revision FROM daily_reports").fetchone()
            self.assertEqual((row["event_count"], row["total"], row["revision"]),
                             (2, Decimal("34"), 2))


if __name__ == "__main__":
    unittest.main()
