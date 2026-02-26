"""
FastAPI 票券購買入口
- POST /buy       → 將搶購請求送入 Kafka，回傳 202 + order_id
- GET  /status/{order_id} → 查詢訂單狀態（從 Redis）
- GET  /inventory/{event_id} → 查詢剩餘票數
- GET  /health    → 健康檢查
"""
import logging
import threading
from contextlib import asynccontextmanager

import redis
from confluent_kafka import Producer
from fastapi import FastAPI
from prometheus_client import start_http_server

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    REDIS_HOST, REDIS_PORT, REDIS_DB,
    PROMETHEUS_API_PORT,
)
from api.routes import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s [API] %(message)s")
logger = logging.getLogger(__name__)


# ─── Lifespan ─────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start Prometheus metrics server in background thread
    threading.Thread(
        target=start_http_server, args=(PROMETHEUS_API_PORT,), daemon=True
    ).start()
    logger.info(f"Prometheus metrics on :{PROMETHEUS_API_PORT}")

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "linger.ms": 5,
        "batch.size": 65536,
        "compression.type": "lz4",
    })

    redis_client = redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True
    )
    redis_client.ping()
    logger.info("Redis connected")

    app.state.producer = producer
    app.state.redis_client = redis_client

    yield

    app.state.producer.flush(timeout=5)
    logger.info("Kafka producer flushed")


# ─── App ──────────────────────────────────────────────────────────────────────
app = FastAPI(title="Ticket Rush API", lifespan=lifespan)
app.include_router(router)

