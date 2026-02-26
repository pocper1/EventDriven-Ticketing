import json
import time
import uuid
import random
import logging
from fastapi import APIRouter, HTTPException, Request

from config.settings import KAFKA_TOPIC_ORDERS
from metrics.metrics import (
    tickets_requested_total,
    kafka_messages_produced_total,
    kafka_produce_duration_seconds,
    inventory_remaining,
)
from api.models import BuyRequest, BuyResponse, ReleaseRandomRequest, ReleaseRequest

logger = logging.getLogger(__name__)
router = APIRouter()

def _delivery_callback(err, msg):
    if err:
        logger.error(f"Delivery failed: {err}")
    else:
        kafka_messages_produced_total.labels(topic=msg.topic()).inc()

@router.post("/buy", response_model=BuyResponse, status_code=202)
async def buy_ticket(req: BuyRequest, request: Request):
    order_id = str(uuid.uuid4())
    message = {
        "order_id": order_id,
        "user_id":  req.user_id,
        "event_id": req.event_id,
        "quantity": req.quantity,
        "timestamp": time.time(),
    }

    t0 = time.perf_counter()
    producer = request.app.state.producer
    producer.produce(
        KAFKA_TOPIC_ORDERS,
        key=req.user_id.encode(),
        value=json.dumps(message).encode(),
        callback=_delivery_callback,
    )
    producer.poll(0)  # 非阻塞，觸發 callback
    kafka_produce_duration_seconds.observe(time.perf_counter() - t0)

    tickets_requested_total.labels(event_id=req.event_id).inc()

    return BuyResponse(
        order_id=order_id,
        status="queued",
        message="Order queued, will be processed shortly.",
    )

@router.get("/status/{order_id}")
async def get_order_status(order_id: str, request: Request):
    key = f"order:status:{order_id}"
    redis_client = request.app.state.redis_client
    status = redis_client.hgetall(key)
    if not status:
        raise HTTPException(status_code=404, detail="Order not found or still processing")
    return status

@router.get("/inventory/{event_id}")
async def get_inventory(event_id: str, request: Request):
    key = f"ticket:inventory:{event_id}"
    redis_client = request.app.state.redis_client
    remaining = redis_client.get(key)
    if remaining is None:
        raise HTTPException(status_code=404, detail="Event not found")
    count = int(remaining)
    inventory_remaining.labels(event_id=event_id).set(count)
    return {"event_id": event_id, "remaining": count}

@router.get("/health")
async def health():
    return {"status": "ok", "time": time.time()}

@router.post("/admin/release_random")
async def release_random_tickets(req: ReleaseRandomRequest, request: Request):
    """隨機大量釋票 (Admin)"""
    key = f"ticket:inventory:{req.event_id}"
    redis_client = request.app.state.redis_client
    release_qty = random.randint(req.min_quantity, req.max_quantity)
    new_inventory = redis_client.incrby(key, release_qty)
    return {"event_id": req.event_id, "added": release_qty, "new_inventory": new_inventory}

@router.post("/admin/release")
async def release_tickets(req: ReleaseRequest, request: Request):
    """指定數量釋票 (Admin)"""
    key = f"ticket:inventory:{req.event_id}"
    redis_client = request.app.state.redis_client
    new_inventory = redis_client.incrby(key, req.quantity)
    return {"event_id": req.event_id, "added": req.quantity, "new_inventory": new_inventory}
