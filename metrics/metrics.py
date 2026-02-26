from prometheus_client import Counter, Gauge, Histogram, REGISTRY

# ─── Counters ─────────────────────────────────────────────────────────────────

tickets_requested_total = Counter(
    "tickets_requested_total",
    "Total ticket purchase requests received",
    ["event_id"],
)

tickets_sold_total = Counter(
    "tickets_sold_total",
    "Total tickets successfully sold",
    ["event_id"],
)

tickets_rejected_total = Counter(
    "tickets_rejected_total",
    "Total ticket requests rejected due to sold-out",
    ["event_id"],
)

kafka_messages_produced_total = Counter(
    "kafka_messages_produced_total",
    "Total messages produced to Kafka",
    ["topic"],
)

kafka_messages_consumed_total = Counter(
    "kafka_messages_consumed_total",
    "Total messages consumed from Kafka",
    ["topic"],
)

# ─── Gauges ───────────────────────────────────────────────────────────────────

inventory_remaining = Gauge(
    "inventory_remaining",
    "Current remaining ticket inventory",
    ["event_id"],
)

# ─── Histograms ───────────────────────────────────────────────────────────────

order_processing_duration_seconds = Histogram(
    "order_processing_duration_seconds",
    "End-to-end order processing time in the consumer",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5],
)

kafka_produce_duration_seconds = Histogram(
    "kafka_produce_duration_seconds",
    "Time taken to produce a message to Kafka",
    buckets=[0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1],
)
