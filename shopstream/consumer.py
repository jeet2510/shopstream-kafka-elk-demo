import json
import os
import random
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
CONSUMER_GROUP = os.getenv("KAFKA_GROUP_ID", "order-processor-group")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")


def wait_for_elasticsearch():
    for attempt in range(1, 31):
        try:
            r = requests.get(f"{ES_URL}/_cluster/health", timeout=3)
            if r.ok:
                print(f"[Worker] Connected to Elasticsearch at {ES_URL}")
                return
        except Exception as exc:
            print(f"[Worker] Waiting for Elasticsearch ({attempt}/30): {exc}")
        time.sleep(2)


def ensure_indices():
    # Explicit keyword mappings make Kibana filters & aggregations clean
    orders_mapping = {
        "mappings": {
            "properties": {
                "order_id": {"type": "keyword"},
                "event_id": {"type": "keyword"},
                "timestamp": {"type": "date"},
                "processed_at": {"type": "date"},
                "customer": {"type": "keyword"},
                "city": {"type": "keyword"},
                "product": {"type": "keyword"},
                "category": {"type": "keyword"},
                "payment_method": {"type": "keyword"},
                "status": {"type": "keyword"},
                "unit_price": {"type": "integer"},
                "quantity": {"type": "integer"},
                "total_amount": {"type": "integer"},
                "processing_ms": {"type": "integer"},
                "kafka_topic": {"type": "keyword"},
                "kafka_partition": {"type": "integer"},
                "kafka_offset": {"type": "long"},
                "kafka_key": {"type": "keyword"},
                "error_reason": {"type": "text"},
            }
        }
    }
    logs_mapping = {
        "mappings": {
            "properties": {
                "@timestamp": {"type": "date"},
                "level": {"type": "keyword"},
                "service": {"type": "keyword"},
                "order_id": {"type": "keyword"},
                "city": {"type": "keyword"},
                "status": {"type": "keyword"},
                "kafka_partition": {"type": "integer"},
                "kafka_offset": {"type": "long"},
                "message": {"type": "text"},
            }
        }
    }
    for name, body in [("orders", orders_mapping), ("app-logs", logs_mapping)]:
        r = requests.head(f"{ES_URL}/{name}", timeout=5)
        if r.status_code == 404:
            created = requests.put(f"{ES_URL}/{name}", json=body, timeout=5)
            print(f"[Worker] Created Elasticsearch index '{name}': HTTP {created.status_code}")


def write_log(level, order_id, city, status, partition, offset, message):
    doc = {
        "@timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "service": "order-worker",
        "order_id": order_id,
        "city": city,
        "status": status,
        "kafka_partition": partition,
        "kafka_offset": offset,
        "message": message,
    }
    requests.post(f"{ES_URL}/app-logs/_doc", json=doc, timeout=5)


def process_message(msg):
    start = time.time()
    order = msg.value
    # Simulate brief microservice work (payment check + email notification)
    time.sleep(random.uniform(0.05, 0.25))
    failed = bool(order.get("simulate_failure", False))
    status = "FAILED" if failed else "COMPLETED"
    error_reason = "Payment gateway declined transaction" if failed else None
    processing_ms = int((time.time() - start) * 1000)

    order_doc = {
        **order,
        "status": status,
        "error_reason": error_reason,
        "processing_ms": processing_ms,
        "processed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_topic": msg.topic,
        "kafka_partition": msg.partition,
        "kafka_offset": msg.offset,
        "kafka_key": msg.key,
    }
    # Index order document into Elasticsearch
    requests.post(f"{ES_URL}/orders/_doc/{order['order_id']}-{order['event_id']}", json=order_doc, timeout=5)

    # Index structured application log into Elasticsearch for Kibana debugging
    if failed:
        log_msg = (
            f"Order {order['order_id']} FAILED for {order['customer']} "
            f"(₹{order['total_amount']}, {order['payment_method']}) — {error_reason}"
        )
        write_log("ERROR", order["order_id"], order["city"], status, msg.partition, msg.offset, log_msg)
        print(f"[Worker][ERROR] p={msg.partition} off={msg.offset} | {log_msg}")
    else:
        log_msg = (
            f"Order {order['order_id']} COMPLETED for {order['customer']} "
            f"({order['quantity']}x {order['product']}, ₹{order['total_amount']}) in {processing_ms}ms — email queued"
        )
        write_log("INFO", order["order_id"], order["city"], status, msg.partition, msg.offset, log_msg)
        print(f"[Worker][INFO]  p={msg.partition} off={msg.offset} | {log_msg}")


def main():
    wait_for_elasticsearch()
    ensure_indices()

    consumer = None
    for attempt in range(1, 31):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=CONSUMER_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                key_deserializer=lambda k: k.decode("utf-8") if k else None,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
            print(f"[Worker] Listening on topic='{KAFKA_TOPIC}' group='{CONSUMER_GROUP}'")
            break
        except Exception as exc:
            print(f"[Worker] Waiting for Kafka ({attempt}/30): {exc}")
            time.sleep(2)

    if consumer is None:
        raise RuntimeError("Could not connect to Kafka")

    for msg in consumer:
        try:
            process_message(msg)
        except Exception as exc:
            print(f"[Worker] Failed to process message: {exc}")


if __name__ == "__main__":
    main()
