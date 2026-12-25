"""Validation and deterministic transformation for PBEL pipeline records."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Iterable


class PipelineError(RuntimeError):
    def __init__(self, public_message: str) -> None:
        super().__init__(public_message)
        self.public_message = public_message


@dataclass(frozen=True)
class InboundRecord:
    value: Any = None
    error: str | None = None


def validate_record(value: Any) -> tuple[dict[str, Any], str]:
    if not isinstance(value, dict) or not value:
        raise ValueError("Record must be a non-empty JSON object.")
    try:
        serialized = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValueError("Record must contain valid JSON values.") from exc
    if len(serialized.encode("utf-8")) > 1_048_576:
        raise ValueError("Record exceeds the 1 MiB size limit.")

    source_id = next(
        (value.get(key) for key in ("event_id", "id", "_id") if value.get(key) is not None),
        None,
    )
    if source_id is None:
        source_id = hashlib.sha256(
            json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
    elif not isinstance(source_id, (str, int)) or isinstance(source_id, bool):
        raise ValueError("event_id, id, or _id must be a string or integer.")
    event_id = str(source_id).strip()
    if not event_id or len(event_id) > 256:
        raise ValueError("event_id, id, or _id must be non-empty and at most 256 characters.")

    source_dataset = next(
        (value.get(key) for key in ("dataset", "type") if value.get(key) is not None),
        "events",
    )
    if not isinstance(source_dataset, str) or not source_dataset.strip():
        raise ValueError("dataset or type must be a non-empty string when present.")
    dataset = re.sub(r"[^a-z0-9]+", "_", source_dataset.strip().lower()).strip("_")
    if not dataset:
        raise ValueError("dataset or type must contain at least one letter or number.")

    timestamp = next(
        (value.get(key) for key in ("timestamp", "event_timestamp", "occurred_at", "created_at") if value.get(key) is not None),
        None,
    )
    normalized_timestamp = None
    if timestamp is not None:
        if isinstance(timestamp, (int, float)) and not isinstance(timestamp, bool):
            if not math.isfinite(timestamp):
                raise ValueError("Numeric event timestamp must be finite.")
            try:
                seconds = timestamp / 1000 if abs(timestamp) >= 1_000_000_000_000 else timestamp
                parsed_timestamp = datetime.fromtimestamp(seconds, tz=timezone.utc)
            except (OverflowError, OSError, ValueError) as exc:
                raise ValueError("Numeric event timestamp is out of range.") from exc
        elif isinstance(timestamp, str):
            try:
                parsed_timestamp = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            except ValueError as exc:
                raise ValueError("Event timestamp must be a valid ISO 8601 value.") from exc
            if parsed_timestamp.tzinfo is None:
                raise ValueError("Event timestamp must include a timezone.")
        else:
            raise ValueError("Event timestamp must be ISO 8601 text or a Unix timestamp.")
        normalized_timestamp = parsed_timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    return {
        "event_id": event_id,
        "dataset": dataset,
        "timestamp": normalized_timestamp,
        "payload": value,
    }, event_id


def transform_record(record: dict[str, Any], ingested_at: str | None = None) -> dict[str, Any]:
    event_id = record["event_id"]
    stable_id = hashlib.sha256(event_id.encode("utf-8")).hexdigest()
    return {
        "_id": f"pbel-{stable_id}",
        "event_id": event_id,
        "dataset": record["dataset"],
        "event_timestamp": record["timestamp"],
        "payload": record["payload"],
        "ingested_at": ingested_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "pipeline_version": "1",
    }


def process_batch(
    records: Iterable[InboundRecord],
    deliver: Callable[[dict[str, Any]], bool],
    commit: Callable[[], None] | None = None,
    destination: str = "Cloudant",
) -> dict[str, Any]:
    outcomes: list[dict[str, Any]] = []
    failures: list[dict[str, str]] = []
    received = 0
    valid = 0
    delivered = 0
    output_documents: list[dict[str, Any]] = []

    for inbound in records:
        received += 1
        if inbound.error:
            outcomes.append({
                "record_id": "unidentified",
                "dataset": "—",
                "processed_at": None,
                "quality": "Failed",
                "result": "Rejected",
                "error": inbound.error,
            })
            failures.append({"stage": "validate", "message": inbound.error})
            continue

        try:
            normalized, event_id = validate_record(inbound.value)
        except ValueError as exc:
            message = str(exc)
            raw_id = inbound.value.get("event_id") if isinstance(inbound.value, dict) else None
            outcomes.append({
                "record_id": raw_id.strip()[:80] if isinstance(raw_id, str) and raw_id.strip() else "unidentified",
                "dataset": str(inbound.value.get("dataset", "—"))[:80] if isinstance(inbound.value, dict) else "—",
                "processed_at": None,
                "quality": "Failed",
                "result": "Rejected",
                "error": message,
            })
            failures.append({"stage": "validate", "message": message})
            continue

        valid += 1
        document = transform_record(normalized)
        try:
            duplicate = deliver(document)
        except PipelineError as exc:
            message = exc.public_message
            outcomes.append({
                "record_id": event_id[:80],
                "dataset": normalized["dataset"],
                "processed_at": document["ingested_at"],
                "quality": "Passed",
                "result": "Delivery failed",
                "error": message,
            })
            failures.append({"stage": "deliver", "message": message})
            continue

        delivered += 1
        output_documents.append(document)
        outcomes.append({
            "record_id": event_id[:80],
            "dataset": normalized["dataset"],
            "processed_at": document["ingested_at"],
            "quality": "Passed",
            "result": "Already delivered" if duplicate else f"Delivered to {destination}",
            "error": None,
        })

    if received == 0:
        status = "idle"
    elif failures:
        status = "failed"
    else:
        status = "complete"

    if status == "complete" and commit is not None:
        try:
            commit()
        except PipelineError as exc:
            failures.append({
                "stage": "ingest",
                "message": exc.public_message,
            })
            status = "failed"

    return {
        "status": status,
        "received": received,
        "valid": valid,
        "delivered": delivered,
        "rejected": sum(1 for item in outcomes if item["result"] == "Rejected"),
        "quality_percent": round(valid * 100 / received, 1) if received else None,
        "records": outcomes,
        "output_documents": output_documents,
        "failures": failures,
    }
