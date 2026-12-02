"""Kinesis Firehose transform Lambda: enrich + extract dynamic-partitioning keys.

Sits on the warehouse archive lane (Branch B) only:
  Kinesis -> Firehose -> (this Lambda) -> Dynamic Partitioning -> Parquet (Glue catalog)
          -> s3://raw/events/dt=/hour=/event_type= -> SQS -> Snowpipe -> RAW.EVENTS

The ~70ms alert lane (Branch A) is a *separate* EFO Lambda (ingestion/alert_lambda/)
that bypasses Firehose and Snowflake entirely.

WHY this Lambda stays "lightweight":
  * It runs on the hot path of every event (~5k evt/s); any per-record latency or cost
    is multiplied across the stream. No external calls (DB/HTTP) here, ever.
  * Enrichment is limited to deterministic, idempotent metadata extraction; real
    business logic lives in Snowflake/dbt where it is testable and cheap to change.
  * Returning result="ProcessingFailed" (instead of swallowing) lets Firehose retry
    NumberOfRetries=3 then quarantine to the error prefix — malformed events are never
    silently dropped.
"""

import base64
import json
import os
import uuid
from datetime import datetime, timezone

# The 5 business topics. Partitioning by event_type aligns Snowflake micro-partitions
# with the dominant query predicate, so a "today's orders" scan prunes fast.
EVENT_TYPES = {"orders", "payments", "inventory", "customers", "promotions"}
SCHEMA_VERSION = os.environ.get("SCHEMA_VERSION", "1.0")


def _utc_now():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def enrich(payload: dict) -> dict:
    """Deterministic, side-effect-free enrichment of a single event.

    Returns a flat record. `payload` is re-serialized as a JSON *string* so the
    Firehose Parquet conversion uses a stable all-string union schema across the 5
    topics (nested structs in the Glue catalog would otherwise drift per topic).
    Snowflake parses it back with PARSE_JSON() in CURATED.
    """
    event_ts = payload.get("event_ts") or payload.get("timestamp") or _utc_now()
    event_type = payload.get("event_type") or payload.get("topic") or "unknown"

    return {
        "event_id": payload.get("event_id") or str(uuid.uuid4()),  # idempotency key
        "event_ts": event_ts,                                      # business timestamp
        "ingest_ts": _utc_now(),                                   # wall-clock arrival
        "event_type": event_type if event_type in EVENT_TYPES else "unknown",
        "store_id": payload.get("store_id"),
        "source": payload.get("source", "unknown"),                # pos | app | kiosk
        "schema_version": SCHEMA_VERSION,
        "payload": json.dumps(payload.get("data") or payload, separators=(",", ":")),
    }


def partition_keys(event_ts: str, event_type: str) -> dict:
    """Firehose dynamic-partitioning keys. dt/hour derive from the *business*
    timestamp (event_ts) so a partition is stable even if a batch is replayed days
    later — critical for backfills and reprocessing."""
    try:
        dt = datetime.fromisoformat(event_ts.replace("Z", "+00:00"))
    except (ValueError, AttributeError, TypeError):
        dt = datetime.now(timezone.utc)

    return {
        "dt": dt.strftime("%Y-%m-%d"),
        "hour": dt.strftime("%H"),
        "event_type": event_type if event_type in EVENT_TYPES else "unknown",
    }


def lambda_handler(event, context):
    output = []

    for record in event.get("records", []):
        record_id = record["recordId"]
        try:
            payload = json.loads(base64.b64decode(record["data"]).decode("utf-8"))
            enriched = enrich(payload)
            keys = partition_keys(enriched["event_ts"], enriched["event_type"])

            output.append(
                {
                    "recordId": record_id,
                    "result": "Ok",
                    "data": base64.b64encode(
                        json.dumps(enriched, separators=(",", ":")).encode("utf-8")
                    ).decode("utf-8"),
                    # Firehose reads these keys for dynamic partitioning.
                    "metadata": {"partitionKeys": keys},
                }
            )
        except Exception:
            # Firehose retries then routes to the error prefix — fail loud, not silent.
            output.append(
                {
                    "recordId": record_id,
                    "result": "ProcessingFailed",
                    "data": record["data"],  # pass through unmodified for quarantine
                }
            )

    return {"records": output}
