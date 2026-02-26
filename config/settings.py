import os
from dotenv import load_dotenv

load_dotenv()

# ─── Kafka ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_ORDERS      = os.getenv("KAFKA_TOPIC_ORDERS",  "ticket-orders")
KAFKA_TOPIC_RESULTS     = os.getenv("KAFKA_TOPIC_RESULTS", "ticket-results")
KAFKA_TOPIC_DLQ         = os.getenv("KAFKA_TOPIC_DLQ",     "ticket-dlq")
KAFKA_CONSUMER_GROUP    = os.getenv("KAFKA_CONSUMER_GROUP", "ticket-consumer-group")

# ─── Redis ────────────────────────────────────────────────────────────────────
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB   = int(os.getenv("REDIS_DB",   "0"))

# ─── PostgreSQL ───────────────────────────────────────────────────────────────
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/tickets"
)

# ─── Prometheus ───────────────────────────────────────────────────────────────
PROMETHEUS_API_PORT      = int(os.getenv("PROMETHEUS_API_PORT",      "8001"))
PROMETHEUS_CONSUMER_PORT = int(os.getenv("PROMETHEUS_CONSUMER_PORT", "8002"))

# ─── API ──────────────────────────────────────────────────────────────────────
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))

# ─── App ──────────────────────────────────────────────────────────────────────
DEFAULT_EVENT_ID  = os.getenv("DEFAULT_EVENT_ID",  "event_001")
DEFAULT_INVENTORY = int(os.getenv("DEFAULT_INVENTORY", "1000"))
