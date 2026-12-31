"""Stateless, bounded PulseETL transform sandbox. No database or Kafka writes."""
import math
from pathlib import Path
from time import monotonic
from uuid import uuid4

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app.transform.normalizer import Deduplicator, Normalizer
from app.transform.validator import AnomalyDetector, SchemaValidator, ValidationOutcome

app = FastAPI(title="PulseETL Transform Sandbox", description="Synthetic-data transform; no database persistence.")
assets = Path(__file__).parent / "demo_static"
app.mount("/assets", StaticFiles(directory=assets), name="assets")


class BodyLimit:
    """Reject oversized bodies before parsing or buffering beyond the limit."""
    def __init__(self, app, limit=262144):
        self.app, self.limit = app, limit

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] != "POST":
            return await self.app(scope, receive, send)
        body = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            if len(body) + len(chunk) > self.limit:
                response = JSONResponse({"detail": "Request exceeds 256 KiB"}, status_code=413)
                return await response(scope, receive, send)
            body.extend(chunk)
            if not message.get("more_body", False):
                break
        delivered = False
        async def replay():
            nonlocal delivered
            if delivered:
                return await receive()
            delivered = True
            return {"type": "http.request", "body": bytes(body), "more_body": False}
        return await self.app(scope, replay, send)


app.add_middleware(BodyLimit)


# Keep the event response stable and expose only the identity fields
# needed to distinguish accepted transactions and page views.
OUTPUT_FIELDS = ("event_id", "event_type", "timestamp", "user_id", "amount", "currency")
IDENTITY_FIELDS = {
    "transaction": ("record_type", "transaction_id"),
    "pageview": ("record_type", "session_id", "path"),
}


class Batch(BaseModel):
    records: list[dict] = Field(min_length=1, max_length=200)


@app.get("/", include_in_schema=False)
def home():
    return FileResponse(assets / "index.html")


@app.get("/health")
def health():
    return {"status": "healthy", "persistence": False}


@app.post("/api/transform")
def process(batch: Batch):
    start = monotonic()
    normalize, validator = Normalizer(), SchemaValidator()
    dedup, anomaly = Deduplicator(window_seconds=60), AnomalyDetector()
    accepted, rejects = [], []
    duplicates, flagged, anomalies = 0, 0, 0

    for index, raw in enumerate(batch.records, 1):
        if len(raw) > 32 or any(not isinstance(k, str) or len(k) > 100 for k in raw):
            rejects.append({"row": index, "reason": "Invalid or oversized record"})
            continue
        if any(not isinstance(v, (str, int, float, bool, type(None))) or
               isinstance(v, str) and len(v) > 500 or
               isinstance(v, float) and not math.isfinite(v) or
               isinstance(v, int) and abs(v) > 10**15 for v in raw.values()):
            rejects.append({"row": index, "reason": "Fields must be bounded primitive values"})
            continue
        if any(isinstance(raw.get(key), bool) for key in ("amount", "amt", "price", "timestamp", "ts", "time")):
            rejects.append({"row": index, "reason": "Boolean amounts and timestamps are invalid"})
            continue
        row = normalize.normalize(raw)
        if any(raw.get(key) is not None for key in ("amount", "amt", "price")) and row.get("amount") is None:
            rejects.append({"row": index, "reason": "Invalid amount"})
            continue
        if any(raw.get(key) is not None for key in ("timestamp", "ts", "time")) and row.get("timestamp") is None:
            rejects.append({"row": index, "reason": "Invalid timestamp"})
            continue
        result = validator.validate(row)
        if result.outcome == ValidationOutcome.REJECTED:
            rejects.append({"row": index, "reason": "; ".join(result.errors)})
            continue
        if dedup.deduplicate(row) is None:
            duplicates += 1
            continue
        flagged += int(result.outcome == ValidationOutcome.FLAGGED)
        if row.get("amount") is not None and anomaly.check_amount(row["amount"]):
            anomalies += 1
        fields = OUTPUT_FIELDS + IDENTITY_FIELDS.get(row.get("record_type"), ())
        accepted.append({key: row.get(key) for key in fields})
    return {"run_id": str(uuid4())[:8], "received": len(batch.records), "accepted": len(accepted),
            "rejected": len(rejects), "duplicates": duplicates, "flagged": flagged,
            "anomalies": anomalies, "duration_ms": round((monotonic() - start) * 1000, 2),
            "persisted": 0, "rows": accepted, "rejections": rejects}
