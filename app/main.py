"""HTTP API и два фоновых цикла: microbatch и SQL batch-снимок."""

from datetime import date, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
import signal
import threading

from app.pipeline import (EventConflict, InvalidEvent, connect, ingest, init_schema,
                          process_batch, read_metrics, read_status, refresh_reports)


LOG = logging.getLogger("lab2")
STOP = threading.Event()
WORKERS = []


def encode(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)  # Точные десятичные значения в JSON, без потерь float.
    raise TypeError(f"Cannot encode {type(value)}")


def run_periodically(name, action, interval):
    while not STOP.is_set():
        try:
            with connect() as conn:
                changed = action(conn)
            if changed:
                LOG.info("%s: changed=%s", name, changed)
        except Exception:
            LOG.exception("%s failed; transaction rolled back, retry next tick", name)
        STOP.wait(interval)


class Handler(BaseHTTPRequestHandler):
    def send_json(self, status, data):
        body = json.dumps(data, default=encode, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        try:
            if self.path == "/health":
                with connect() as conn:
                    conn.execute("SELECT 1")
                alive = bool(WORKERS) and all(worker.is_alive() for worker in WORKERS)
                self.send_json(200 if alive else 503,
                               {"status": "ok" if alive else "worker unavailable",
                                "workers_alive": alive})
            elif self.path == "/metrics":
                self.send_json(200, read_metrics())
            elif self.path == "/reports":
                self.send_json(200, read_metrics(reports=True))
            elif self.path == "/status":
                self.send_json(200, read_status())
            else:
                self.send_json(404, {"error": "Unknown endpoint"})
        except Exception:
            LOG.exception("GET failed")
            self.send_json(503, {"error": "Database unavailable; retry later"})

    def do_POST(self):
        if self.path != "/events":
            self.send_json(404, {"error": "Unknown endpoint"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 4096:
                raise InvalidEvent("Тело JSON должно занимать 1–4096 байт")
            payload = json.loads(self.rfile.read(length), parse_float=Decimal)
            result = ingest(payload)
            self.send_json(201 if result == "accepted" else 200,
                           {"status": result, "event_id": payload["event_id"]})
        except EventConflict as exc:
            self.send_json(409, {"error": str(exc)})
        except (InvalidEvent, ValueError, UnicodeDecodeError) as exc:
            self.send_json(400, {"error": str(exc)})
        except Exception:
            LOG.exception("POST failed")
            self.send_json(503, {"error": "No acknowledgement; retry with the same event_id"})

    def log_message(self, fmt, *args):
        LOG.info("HTTP %s", fmt % args)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    init_schema()
    WORKERS.extend([
        threading.Thread(target=run_periodically,
                         args=("stream", process_batch, float(os.getenv("STREAM_INTERVAL", "1"))),
                         daemon=True),
        threading.Thread(target=run_periodically,
                         args=("batch", refresh_reports, float(os.getenv("REPORT_INTERVAL", "5"))),
                         daemon=True),
    ])
    for worker in WORKERS:
        worker.start()
    server = ThreadingHTTPServer(("0.0.0.0", int(os.getenv("PORT", "8000"))), Handler)

    def stop(signum, frame):
        STOP.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    LOG.info("Listening on :%s; stream tick=%ss, batch tick=%ss", server.server_port,
             os.getenv("STREAM_INTERVAL", "1"), os.getenv("REPORT_INTERVAL", "5"))
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        server.server_close()
        for worker in WORKERS:
            worker.join(timeout=6)


if __name__ == "__main__":
    main()
