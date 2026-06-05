FROM python:3.12-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY producer.py .

# Health check
HEALTHCHECK --interval=15s --timeout=5s --retries=3 --start-period=5s \
    CMD python -c "import websockets, asyncio; asyncio.run(websockets.connect('ws://localhost:8765').__aenter__())" 2>/dev/null && echo ok

# Run the service
CMD ["python", "producer.py"]
