"""
WebSocket Producer Service
--------------------------
Simulates a real-time data source (market ticks, IoT sensors, event streams).
Broadcasts JSON messages to all connected clients at a configurable tick rate.

In production you would replace the data generators here with actual upstream
feeds: Kafka consumer, REST poll loop, hardware serial reader, etc.
"""

import asyncio
import json
import logging
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone
from typing import Set

import websockets
from websockets.server import WebSocketServerProtocol

# ---------------------------------------------------------------------------
# Config (all overridable via environment variables)
# ---------------------------------------------------------------------------
HOST = os.getenv("WS_HOST", "0.0.0.0")
PORT = int(os.getenv("WS_PORT", "8765"))
TICK_INTERVAL_MS = int(os.getenv("TICK_INTERVAL_MS", "500"))   # ms between ticks
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10"))                 # records per tick
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("ws.producer")

# ---------------------------------------------------------------------------
# Connected client registry
# ---------------------------------------------------------------------------
CLIENTS: Set[WebSocketServerProtocol] = set()

# ---------------------------------------------------------------------------
# Data generators
# (swap these out for real data sources without touching the server loop)
# ---------------------------------------------------------------------------

_SYMBOLS = ["BTC-USD", "ETH-USD", "SOL-USD", "AVAX-USD", "MATIC-USD"]
_SENSOR_IDS = [f"SENSOR-{i:03d}" for i in range(1, 21)]

_prices: dict[str, float] = {sym: random.uniform(100, 50_000) for sym in _SYMBOLS}


def _market_tick() -> dict:
    """Simulated market price tick with realistic random walk."""
    symbol = random.choice(_SYMBOLS)
    old_price = _prices[symbol]
    pct_change = random.gauss(0, 0.001)          # 0.1 % std
    new_price = max(0.01, old_price * (1 + pct_change))
    _prices[symbol] = new_price
    volume = random.uniform(0.1, 500.0)
    return {
        "event_type": "market_tick",
        "symbol": symbol,
        "price": round(new_price, 6),
        "bid": round(new_price * 0.9999, 6),
        "ask": round(new_price * 1.0001, 6),
        "volume": round(volume, 4),
        "exchange": random.choice(["NYSE", "NASDAQ", "BINANCE", "COINBASE"]),
    }


def _sensor_reading() -> dict:
    """Simulated IoT sensor reading."""
    sensor_id = random.choice(_SENSOR_IDS)
    return {
        "event_type": "sensor_reading",
        "sensor_id": sensor_id,
        "temperature": round(random.gauss(22.0, 3.0), 3),
        "humidity": round(random.uniform(30.0, 90.0), 3),
        "pressure": round(random.gauss(1013.25, 5.0), 3),
        "battery_pct": round(random.uniform(10.0, 100.0), 1),
        "location": {
            "lat": round(random.uniform(24.0, 25.5), 6),   # Abu Dhabi bounding box
            "lon": round(random.uniform(54.0, 55.5), 6),
        },
        "status": random.choices(["OK", "WARN", "ERROR"], weights=[85, 10, 5])[0],
    }


_GENERATORS = [_market_tick, _sensor_reading]


def generate_batch(size: int) -> list[dict]:
    """Generate a mixed batch of records."""
    records = []
    for _ in range(size):
        generator = random.choice(_GENERATORS)
        record = generator()
        record.update({
            "event_id": str(uuid.uuid4()),
            "produced_at": datetime.now(timezone.utc).isoformat(),
            "producer_version": "1.0.0",
        })
        records.append(record)
    return records


# ---------------------------------------------------------------------------
# WebSocket server handlers
# ---------------------------------------------------------------------------

async def register(ws: WebSocketServerProtocol) -> None:
    CLIENTS.add(ws)
    log.info("Client connected: %s  total=%d", ws.remote_address, len(CLIENTS))


async def unregister(ws: WebSocketServerProtocol) -> None:
    CLIENTS.discard(ws)
    log.info("Client disconnected: %s  total=%d", ws.remote_address, len(CLIENTS))


async def handler(ws: WebSocketServerProtocol) -> None:
    await register(ws)
    try:
        # Keep the connection alive; we push data from the broadcaster loop
        await ws.wait_closed()
    finally:
        await unregister(ws)


async def broadcaster() -> None:
    """Push batches of records to all connected clients on every tick."""
    tick_interval = TICK_INTERVAL_MS / 1000.0
    tick_count = 0
    while True:
        await asyncio.sleep(tick_interval)
        if not CLIENTS:
            continue

        batch = generate_batch(BATCH_SIZE)
        payload = json.dumps({
            "tick": tick_count,
            "batch_size": len(batch),
            "records": batch,
        })
        tick_count += 1

        dead: Set[WebSocketServerProtocol] = set()
        for ws in list(CLIENTS):
            try:
                await ws.send(payload)
            except websockets.ConnectionClosed:
                dead.add(ws)

        for ws in dead:
            await unregister(ws)

        if tick_count % 100 == 0:
            log.info("Tick %d | clients=%d | batch_size=%d", tick_count, len(CLIENTS), BATCH_SIZE)


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

async def main() -> None:
    log.info("Starting WebSocket producer on ws://%s:%d", HOST, PORT)
    log.info("Tick interval: %d ms | Batch size: %d", TICK_INTERVAL_MS, BATCH_SIZE)

    loop = asyncio.get_running_loop()
    stop = loop.create_future()

    def _shutdown(sig, frame):  # noqa: ARG001
        log.info("Received %s – shutting down", sig)
        loop.call_soon_threadsafe(stop.set_result, None)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    async with websockets.serve(handler, HOST, PORT):
        broadcast_task = asyncio.create_task(broadcaster())
        await stop
        broadcast_task.cancel()
        try:
            await broadcast_task
        except asyncio.CancelledError:
            pass

    log.info("Producer shut down cleanly")


if __name__ == "__main__":
    asyncio.run(main())
