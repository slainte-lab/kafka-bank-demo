"""
Kafka Bank Demo — FastAPI backend.

Эндпоинты:
  POST /api/transaction   — создать транзакцию (пишет в Kafka)
  GET  /api/stream        — SSE поток всех транзакций в реальном времени
  GET  /api/topics        — список топиков и их конфига
  POST /api/topics        — создать новый топик
  GET  /                  — фронтенд (index.html)
"""

import asyncio
import json
import uuid
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from confluent_kafka import Producer, Consumer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic
from pydantic import BaseModel

KAFKA_BROKER = "localhost:9092"
TRANSACTIONS_TOPIC = "bank-transactions"
FRAUD_TOPIC = "bank-fraud-alerts"
NOTIFICATIONS_TOPIC = "bank-notifications"

app = FastAPI(title="Kafka Bank Demo")

# Mount frontend
FRONTEND_DIR = Path(__file__).parent.parent / "frontend"
app.mount("/static", StaticFiles(directory=str(FRONTEND_DIR)), name="static")


# ── Models ────────────────────────────────────────────────────────────────────

class TransactionRequest(BaseModel):
    user_id: str
    amount: float
    merchant: str
    type: str = "purchase"   # purchase | transfer | withdrawal


class TopicRequest(BaseModel):
    name: str
    partitions: int = 3
    replication_factor: int = 1


# ── Helpers ───────────────────────────────────────────────────────────────────

def get_producer() -> Producer:
    return Producer({"bootstrap.servers": KAFKA_BROKER})


def build_transaction(req: TransactionRequest) -> dict:
    return {
        "transaction_id": f"TXN-{uuid.uuid4().hex[:8].upper()}",
        "user_id": req.user_id,
        "amount": req.amount,
        "currency": "RUB",
        "merchant": req.merchant,
        "type": req.type,
        "timestamp": datetime.utcnow().isoformat(),
        "suspicious": req.amount > 50000,
    }


# ── Routes ────────────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def root():
    return (FRONTEND_DIR / "index.html").read_text(encoding="utf-8")


@app.post("/api/transaction")
async def create_transaction(req: TransactionRequest):
    txn = build_transaction(req)
    producer = get_producer()

    producer.produce(
        TRANSACTIONS_TOPIC,
        key=txn["user_id"],
        value=json.dumps(txn, ensure_ascii=False),
    )

    # Route suspicious to fraud topic too
    if txn["suspicious"]:
        producer.produce(
            FRAUD_TOPIC,
            key=txn["user_id"],
            value=json.dumps(txn, ensure_ascii=False),
        )

    producer.flush()
    return {"ok": True, "transaction": txn}


@app.get("/api/stream")
async def stream_transactions(request: Request):
    """SSE stream — pushes every new transaction to the browser."""

    async def event_generator():
        consumer = Consumer({
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": f"sse-stream-{uuid.uuid4().hex[:6]}",
            "auto.offset.reset": "latest",
        })
        consumer.subscribe([TRANSACTIONS_TOPIC, FRAUD_TOPIC])
        try:
            while True:
                if await request.is_disconnected():
                    break
                msg = consumer.poll(0.5)
                if msg is None:
                    await asyncio.sleep(0.1)
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        yield f"data: {json.dumps({'error': str(msg.error())})}\n\n"
                    continue
                payload = {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "data": json.loads(msg.value()),
                }
                yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
        finally:
            consumer.close()

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/api/topics")
async def list_topics():
    admin = AdminClient({"bootstrap.servers": KAFKA_BROKER})
    metadata = admin.list_topics(timeout=5)
    topics = [
        {"name": name, "partitions": len(t.partitions)}
        for name, t in metadata.topics.items()
        if not name.startswith("__")
    ]
    return {"topics": sorted(topics, key=lambda x: x["name"])}


@app.post("/api/topics")
async def create_topic(req: TopicRequest):
    admin = AdminClient({"bootstrap.servers": KAFKA_BROKER})
    new_topic = NewTopic(req.name, req.partitions, req.replication_factor)
    result = admin.create_topics([new_topic])
    for topic, future in result.items():
        try:
            future.result()
            return {"ok": True, "topic": topic}
        except Exception as e:
            return {"ok": False, "error": str(e)}
