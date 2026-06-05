"""
Ingestion Service
-----------------
Connects to the WebSocket producer, buffers incoming records, and flushes them
to MinIO (Bronze layer) as newline-delimited JSON (NDJSON) files partitioned
by event_type / date / hour.

Architecture decisions:
  - asyncio + websockets for non-blocking I/O
  - In-memory buffer with time-based and size-based flush triggers
  - Each flush writes one .ndjson file per event_type partition to MinIO
  - Prometheus metrics exposed on :9090/metrics for Grafana scraping
  - Retry logic on both the WebSocket connection and MinIO uploads
  - Graceful shutdown drains the buffer before exiting
"""

import asyncio
import json
import logging
import os
import signal
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from io import BytesIO
from typing import Any

import boto3
import websockets
from botocore.exceptions import BotoCoreError, ClientError
from prometheus_client import Counter, Gauge, Histogram, start_http_server

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
WS_URL = os.getenv("WS_URL", "ws://websocket-producer:8765")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "bronze")
FLUSH_INTERVAL_S = int(os.getenv("FLUSH_INTERVAL_S", "30"))       # flush every N seconds
FLUSH_BATCH_SIZE = int(os.getenv("FLUSH_BATCH_SIZE", "1000"))      # or every N records
METRICS_PORT = int(os.getenv("METRICS_PORT", "9091"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
WS_RECONNECT_DELAY_S = int(os.getenv("WS_RECONNECT_DELAY_S", "5"))
MINIO_RETRY_ATTEMPTS = int(os.getenv("MINIO_RETRY_ATTEMPTS", "3"))

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("ingestion")

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------
RECORDS_RECEIVED = Counter(
    "ingestion_records_received_total",
    "Total records received from WebSocket",
    ["event_type"],
)
RECORDS_FLUSHED = Counter(
    "ingestion_records_flushed_total",
    "Total records successfully written to MinIO",
    ["event_type"],
)
FLUSH_ERRORS = Counter(
    "ingestion_flush_errors_total",
    "Total MinIO flush failures",
)
WS_RECONNECTS = Counter(
    "ingestion_ws_reconnects_total",
    "Total WebSocket reconnection attempts",
)
BUFFER_SIZE = Gauge(
    "ingestion_buffer_size_records",
    "Current number of buffered records",
)
FLUSH_DURATION = Histogram(
    "ingestion_flush_duration_seconds",
    "Time taken to flush buffer to MinIO",
    buckets=[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)

# ---------------------------------------------------------------------------
# MinIO client
# ---------------------------------------------------------------------------

def build_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def ensure_bucket(s3, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
        log.info("Bucket '%s' already exists", bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchBucket"):
            s3.create_bucket(Bucket=bucket)
            log.info("Created bucket '%s'", bucket)
        else:
            raise


def s3_key(event_type: str, batch_id: str) -> str:
    """
    Hive-style partition path so Spark/Trino/dbt can auto-discover partitions.

    Example:
      bronze/event_type=market_tick/date=2025-06-01/hour=14/batch_20250601T143022_abc123.ndjson
    """
    now = datetime.now(timezone.utc)
    return (
        f"event_type={event_type}/"
        f"date={now.strftime('%Y-%m-%d')}/"
        f"hour={now.strftime('%H')}/"
        f"batch_{now.strftime('%Y%m%dT%H%M%S')}_{batch_id[:8]}.ndjson"
    )


def upload_to_minio(s3, bucket: str, key: str, records: list[dict]) -> None:
    ndjson_bytes = "\n".join(json.dumps(r) for r in records).encode("utf-8")
    body = BytesIO(ndjson_bytes)
    for attempt in range(1, MINIO_RETRY_ATTEMPTS + 1):
        try:
            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=body,
                ContentType="application/x-ndjson",
                Metadata={
                    "record-count": str(len(records)),
                    "ingested-at": datetime.now(timezone.utc).isoformat(),
                },
            )
            return
        except (BotoCoreError, ClientError) as exc:
            log.warning("MinIO upload attempt %d/%d failed: %s", attempt, MINIO_RETRY_ATTEMPTS, exc)
            if attempt == MINIO_RETRY_ATTEMPTS:
                raise
            body.seek(0)
            time.sleep(2 ** attempt)


# ---------------------------------------------------------------------------
# Buffer
# ---------------------------------------------------------------------------

class RecordBuffer:
    """Thread-safe (asyncio) per-event-type buffer."""

    def __init__(self):
        self._data: dict[str, list[dict]] = defaultdict(list)
        self._lock = asyncio.Lock()

    async def append(self, record: dict) -> int:
        """Append a record; returns total buffer size."""
        event_type = record.get("event_type", "unknown")
        async with self._lock:
            self._data[event_type].append(record)
            total = sum(len(v) for v in self._data.values())
        RECORDS_RECEIVED.labels(event_type=event_type).inc()
        BUFFER_SIZE.set(total)
        return total

    async def drain(self) -> dict[str, list[dict]]:
        """Atomically drain and return all buffered records."""
        async with self._lock:
            snapshot = dict(self._data)
            self._data.clear()
        BUFFER_SIZE.set(0)
        return snapshot


# ---------------------------------------------------------------------------
# Flush coroutine
# ---------------------------------------------------------------------------

async def flush_buffer(buffer: RecordBuffer, s3) -> None:
    snapshot = await buffer.drain()
    if not snapshot:
        return

    batch_id = str(uuid.uuid4())
    with FLUSH_DURATION.time():
        for event_type, records in snapshot.items():
            if not records:
                continue
            key = s3_key(event_type, batch_id)
            try:
                upload_to_minio(s3, MINIO_BUCKET, key, records)
                RECORDS_FLUSHED.labels(event_type=event_type).inc(len(records))
                log.info(
                    "Flushed %d %s records → s3://%s/%s",
                    len(records), event_type, MINIO_BUCKET, key,
                )
            except Exception as exc:
                log.error("Failed to flush %s records: %s", event_type, exc)
                FLUSH_ERRORS.inc()
                # Re-buffer on failure so records are not lost
                for r in records:
                    await buffer.append(r)


# ---------------------------------------------------------------------------
# Periodic flush task
# ---------------------------------------------------------------------------

async def periodic_flusher(buffer: RecordBuffer, s3, stop_event: asyncio.Event) -> None:
    log.info("Periodic flusher started (every %ds or %d records)", FLUSH_INTERVAL_S, FLUSH_BATCH_SIZE)
    while not stop_event.is_set():
        await asyncio.sleep(FLUSH_INTERVAL_S)
        await flush_buffer(buffer, s3)
    # Final drain on shutdown
    log.info("Flusher draining remaining buffer on shutdown...")
    await flush_buffer(buffer, s3)


# ---------------------------------------------------------------------------
# WebSocket consumer
# ---------------------------------------------------------------------------

async def consume_websocket(buffer: RecordBuffer, s3, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            log.info("Connecting to WebSocket: %s", WS_URL)
            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=10,
                close_timeout=5,
            ) as ws:
                log.info("WebSocket connection established")
                async for raw_message in ws:
                    if stop_event.is_set():
                        break
                    try:
                        envelope = json.loads(raw_message)
                        records: list[dict[str, Any]] = envelope.get("records", [])
                        total = 0
                        for record in records:
                            total = await buffer.append(record)

                        # Size-based flush trigger
                        if total >= FLUSH_BATCH_SIZE:
                            log.debug("Batch size threshold reached (%d) – triggering flush", total)
                            await flush_buffer(buffer, s3)

                    except json.JSONDecodeError as exc:
                        log.warning("Malformed JSON message: %s", exc)

        except (websockets.ConnectionClosed, OSError, asyncio.TimeoutError) as exc:
            if stop_event.is_set():
                break
            WS_RECONNECTS.inc()
            log.warning("WebSocket disconnected (%s) – reconnecting in %ds", exc, WS_RECONNECT_DELAY_S)
            await asyncio.sleep(WS_RECONNECT_DELAY_S)

    log.info("WebSocket consumer stopped")


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

async def main() -> None:
    # Start Prometheus metrics endpoint
    start_http_server(METRICS_PORT)
    log.info("Prometheus metrics on :%d/metrics", METRICS_PORT)

    # Build S3/MinIO client
    s3 = build_s3_client()
    ensure_bucket(s3, MINIO_BUCKET)

    stop_event = asyncio.Event()
    buffer = RecordBuffer()

    loop = asyncio.get_running_loop()

    def _shutdown(sig, frame):  # noqa: ARG001
        log.info("Received %s – initiating graceful shutdown", sig)
        loop.call_soon_threadsafe(stop_event.set)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # Run consumer and flusher concurrently
    await asyncio.gather(
        consume_websocket(buffer, s3, stop_event),
        periodic_flusher(buffer, s3, stop_event),
    )

    log.info("Ingestion service stopped cleanly")


if __name__ == "__main__":
    asyncio.run(main())
