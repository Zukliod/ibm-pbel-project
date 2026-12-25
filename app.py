"""Small HTTP API and static UI server for the PBEL data pipeline."""

from __future__ import annotations

import json
import mimetypes
import os
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from connectors import CloudantSink, EventStreamsSource, IntegrationError, Settings, load_settings
from pipeline import InboundRecord, process_batch


ROOT = Path(__file__).resolve().parent
FRONTEND = ROOT / "frontend"
MAX_REQUEST_BYTES = 10 * 1024 * 1024


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class Dashboard:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self._running = False
        self._status = "Configuration error" if settings.mode == "misconfigured" else "Not run"
        self._last_run_at: str | None = None
        self._result: dict[str, Any] | None = None
        self._activities: list[dict[str, str]] = []
        self._stages = self._initial_stages()
        self._last_source_connected = False
        self._last_destination_connected = False

    def _initial_stages(self) -> dict[str, str]:
        if self.settings.mode == "local":
            return {
                "ingest": "Choose a JSON/NDJSON file",
                "validate": "Ready",
                "transform": "Ready",
                "deliver": "Local memory only",
            }
        if self.settings.mode == "ibm_cloud":
            return {
                "ingest": "Configured · not tested",
                "validate": "Ready",
                "transform": "Ready",
                "deliver": "Configured · not tested",
            }
        return {stage: "Configuration error" for stage in ("ingest", "validate", "transform", "deliver")}

    def snapshot(self) -> dict[str, Any]:
        result = self._result or {}
        if self._running:
            status = "Running"
        else:
            status = self._status
        if self.settings.mode == "local":
            mode_label = "LOCAL FILE"
        elif self.settings.mode == "ibm_cloud":
            mode_label = "IBM CLOUD"
        else:
            mode_label = "CONFIGURATION ERROR"
        return {
            "mode": self.settings.mode,
            "mode_label": mode_label,
            "configuration_error": self.settings.configuration_error,
            "status": status,
            "last_run_at": self._last_run_at,
            "received": result.get("received", 0),
            "valid": result.get("valid", 0),
            "delivered": result.get("delivered", 0),
            "rejected": result.get("rejected", 0),
            "quality_percent": result.get("quality_percent"),
            "records": result.get("records", []),
            "failures": result.get("failures", []),
            "activities": list(self._activities),
            "stages": dict(self._stages),
            "security": self._security_state(),
        }

    def output(self) -> dict[str, Any]:
        result = self._result or {}
        return {
            "mode": self.settings.mode,
            "documents": result.get("output_documents", []),
        }

    def _security_state(self) -> dict[str, str]:
        if self.settings.mode == "local":
            return {
                "event_streams": "Not connected",
                "cloudant": "Not connected",
                "credentials": "Not in use",
                "account_controls": "Not verified",
            }
        if self.settings.mode == "misconfigured":
            return {
                "event_streams": "Configuration incomplete",
                "cloudant": "Configuration incomplete",
                "credentials": "Not verified",
                "account_controls": "Not verified",
            }
        return {
            "event_streams": "TLS verified" if self._last_source_connected else "Configured · not verified",
            "cloudant": "TLS/auth verified" if self._last_destination_connected else "Configured · not verified",
            "credentials": "Accepted" if self._last_source_connected and self._last_destination_connected else "Configured · not verified",
            "account_controls": "Verify in IBM Cloud",
        }

    def run(self, records: list[Any] | None) -> tuple[int, dict[str, Any]]:
        if not self._lock.acquire(blocking=False):
            return 409, {"error": "A pipeline run is already in progress."}
        self._running = True
        self._last_source_connected = False
        self._last_destination_connected = False
        try:
            if self.settings.mode == "misconfigured":
                return self._finish_failure(
                    "configuration",
                    self.settings.configuration_error or "IBM Cloud configuration is incomplete.",
                    503,
                )
            if self.settings.mode == "local":
                if records is None:
                    return 400, {"error": "Select a JSON or NDJSON file to run in local mode; no sample data is generated."}
                if not records:
                    return 400, {"error": "The selected input contains no records."}
                if len(records) > 1000:
                    return 413, {"error": "A local batch may contain at most 1,000 records."}
                documents: list[dict[str, Any]] = []

                def deliver_local(document: dict[str, Any]) -> bool:
                    documents.append(document)
                    return False

                result = process_batch(
                    [InboundRecord(value=record) for record in records],
                    deliver_local,
                    destination="local memory",
                )
                result["output_documents"] = documents
                return self._finish(result, 200 if result["status"] in ("complete", "idle") else 422)

            if records is not None:
                return 400, {"error": "IBM Cloud mode reads from Event Streams; local request records are not accepted."}
            try:
                batch = EventStreamsSource(self.settings).fetch_batch()
            except IntegrationError as exc:
                return self._finish_failure("ingest", exc.public_message, 502)
            self._last_source_connected = True
            try:
                result = process_batch(
                    batch.records,
                    CloudantSink(self.settings).deliver,
                    batch.commit,
                    destination="Cloudant",
                )
            finally:
                try:
                    batch.close()
                except IntegrationError as exc:
                    return self._finish_failure("ingest", exc.public_message, 502)
            self._last_destination_connected = result["delivered"] > 0
            if result["status"] == "failed":
                return self._finish(result, 422 if result["rejected"] else 502)
            return self._finish(result, 200)
        finally:
            self._running = False
            self._lock.release()

    def _finish_failure(self, stage: str, message: str, http_status: int) -> tuple[int, dict[str, Any]]:
        result = {
            "status": "failed",
            "received": 0,
            "valid": 0,
            "delivered": 0,
            "rejected": 0,
            "quality_percent": None,
            "records": [],
            "output_documents": [],
            "failures": [{"stage": stage, "message": message}],
        }
        return self._finish(result, http_status)

    def _finish(self, result: dict[str, Any], http_status: int) -> tuple[int, dict[str, Any]]:
        self._last_run_at = utc_now()
        self._result = result
        if result["status"] == "complete":
            self._status = "Complete"
        elif result["status"] == "idle":
            self._status = "No records received"
        else:
            self._status = "Failed"

        if self.settings.mode == "local":
            self._stages = {
                "ingest": "Local file read",
                "validate": "Rejected records" if result["rejected"] else "Passed",
                "transform": "Completed" if result["delivered"] else "No output",
                "deliver": "Local memory only",
            }
        else:
            if not self._last_source_connected:
                self._stages = {stage: "Not reached" for stage in ("validate", "transform", "deliver")}
                self._stages["ingest"] = "Failed"
            else:
                delivery_failed = any(failure["stage"] == "deliver" for failure in result["failures"])
                self._stages = {
                    "ingest": "Connected",
                    "validate": "Rejected records" if result["rejected"] else "Passed" if result["received"] else "No records",
                    "transform": "Completed" if result["valid"] else "No records",
                    "deliver": (
                        "Failed" if delivery_failed
                        else "Written to Cloudant" if self._last_destination_connected
                        else "No records delivered"
                    ),
                }

        timestamp = self._last_run_at
        if result["status"] == "complete":
            title = "Pipeline run completed"
        elif result["status"] == "idle":
            title = "No new records"
        else:
            title = "Pipeline run failed"
        self._activities.insert(0, {
            "title": title,
            "description": (
                f'{result["delivered"]} delivered · {result["rejected"]} rejected · '
                f'{result["received"]} received'
            ),
            "timestamp": timestamp,
            "kind": "error" if result["status"] == "failed" else "success",
        })
        for failure in result["failures"]:
            self._activities.insert(0, {
                "title": f'{failure["stage"].title()} failure',
                "description": failure["message"],
                "timestamp": timestamp,
                "kind": "error",
            })
        self._activities = self._activities[:30]
        self._running = False
        return http_status, self.snapshot()


class RequestHandler(BaseHTTPRequestHandler):
    dashboard = Dashboard(load_settings())

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, filename: str) -> None:
        path = FRONTEND / filename
        try:
            body = path.read_bytes()
        except OSError:
            self.send_error(404)
            return
        content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        self.send_response(200)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; connect-src 'self'; style-src 'self'; script-src 'self'; img-src 'self' data:")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        route = urlsplit(self.path).path
        if route == "/api/status":
            self._send_json(200, self.dashboard.snapshot())
        elif route == "/api/output":
            self._send_json(200, self.dashboard.output())
        elif route == "/healthz":
            self._send_json(200, {"status": "ok"})
        elif route == "/":
            self._send_file("index.html")
        elif route in ("/app.js", "/styles.css"):
            self._send_file(route.lstrip("/"))
        else:
            self.send_error(404)

    def do_POST(self) -> None:
        if urlsplit(self.path).path != "/api/run":
            self.send_error(404)
            return
        try:
            content_length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._send_json(400, {"error": "Invalid Content-Length."})
            return
        if content_length < 0 or content_length > MAX_REQUEST_BYTES:
            self._send_json(413, {"error": "Request exceeds the 10 MiB size limit."})
            return
        records: list[Any] | None = None
        if content_length:
            try:
                body = json.loads(self.rfile.read(content_length))
            except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
                self._send_json(400, {"error": "Request body must be valid JSON."})
                return
            if isinstance(body, list):
                records = body
            elif isinstance(body, dict):
                records = [body]
            else:
                self._send_json(400, {"error": "Request body must be a JSON object or array of objects."})
                return
        status, response = self.dashboard.run(records)
        self._send_json(status, response)

    def log_message(self, format: str, *args: Any) -> None:
        print(f"{self.address_string()} - {format % args}")


def main() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    server = ThreadingHTTPServer((host, port), RequestHandler)
    server.daemon_threads = True
    print(f"PBEL workstation listening on {host}:{port} (mode={RequestHandler.dashboard.settings.mode})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
