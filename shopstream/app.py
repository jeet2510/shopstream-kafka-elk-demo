import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, render_template, request
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")
KIBANA_URL = os.getenv("KIBANA_URL", "http://kibana:5601")

app = Flask(__name__)

CATALOG = [
    {"name": "Wireless Headphones", "category": "Electronics", "price": 2499},
    {"name": "Mechanical Keyboard", "category": "Electronics", "price": 3999},
    {"name": "USB-C Hub", "category": "Accessories", "price": 1299},
    {"name": "Running Shoes", "category": "Fashion", "price": 3499},
    {"name": "Backpack", "category": "Fashion", "price": 1799},
    {"name": "Coffee Maker", "category": "Home", "price": 2999},
    {"name": "Smart Watch", "category": "Electronics", "price": 5999},
    {"name": "Desk Lamp", "category": "Home", "price": 899},
]
CUSTOMERS = ["Aarav", "Diya", "Rohan", "Priya", "Kabir", "Ananya", "Vikram", "Neha"]
CITIES = ["Mumbai", "Delhi", "Bengaluru", "Ahmedabad", "Pune", "Hyderabad", "Jaipur"]
PAYMENT_METHODS = ["UPI", "Card", "NetBanking", "COD"]

_producer = None


def ensure_topic():
    for attempt in range(1, 31):
        try:
            admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="shopstream-admin")
            try:
                admin.create_topics([NewTopic(name=KAFKA_TOPIC, num_partitions=3, replication_factor=1)])
                print(f"[Producer] Created Kafka topic '{KAFKA_TOPIC}' with 3 partitions.")
            except TopicAlreadyExistsError:
                pass
            finally:
                admin.close()
            return
        except Exception as exc:
            print(f"[Producer] Waiting for Kafka ({attempt}/30): {exc}")
            time.sleep(2)


def get_producer():
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
        )
    return _producer


def publish_order(order_payload):
    producer = get_producer()
    # Use customer city as the Kafka key so orders from the same city go to the same partition
    key = order_payload["city"]
    future = producer.send(KAFKA_TOPIC, key=key, value=order_payload)
    metadata = future.get(timeout=10)
    print(
        f"[Producer] Sent order={order_payload['order_id']} "
        f"-> topic={metadata.topic} partition={metadata.partition} offset={metadata.offset} key={key}"
    )
    return {
        "order": order_payload,
        "kafka": {
            "topic": metadata.topic,
            "partition": metadata.partition,
            "offset": metadata.offset,
            "key": key,
        },
    }


def make_order_event(data=None, simulate_fail=None):
    item = random.choice(CATALOG)
    customer = random.choice(CUSTOMERS)
    city = random.choice(CITIES)
    qty = random.randint(1, 3)
    payment = random.choice(PAYMENT_METHODS)
    fail = random.random() < 0.15 if simulate_fail is None else bool(simulate_fail)

    if data:
        customer = (data.get("customer") or customer).strip()
        city = (data.get("city") or city).strip()
        payment = (data.get("payment_method") or payment).strip()
        qty = max(1, min(20, int(data.get("quantity") or 1)))
        product_name = data.get("product") or item["name"]
        matched = next((p for p in CATALOG if p["name"] == product_name), item)
        item = matched
        fail = bool(data.get("simulate_failure", False))

    return {
        "event_id": str(uuid.uuid4())[:8],
        "order_id": f"ORD-{random.randint(10000, 99999)}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "customer": customer,
        "city": city,
        "product": item["name"],
        "category": item["category"],
        "unit_price": item["price"],
        "quantity": qty,
        "total_amount": item["price"] * qty,
        "payment_method": payment,
        "simulate_failure": fail,
    }


@app.route("/")
def index():
    return render_template("index.html", catalog=CATALOG, cities=CITIES, payments=PAYMENT_METHODS)


@app.route("/api/orders", methods=["POST"])
def create_order():
    try:
        data = request.get_json(silent=True) or {}
        event = make_order_event(data=data)
        result = publish_order(event)
        return jsonify({"ok": True, **result}), 201
    except Exception as exc:
        return jsonify({"ok": False, "error": str(exc)}), 500


@app.route("/api/orders/bulk", methods=["POST"])
def create_bulk_orders():
    try:
        data = request.get_json(silent=True) or {}
        count = max(1, min(100, int(data.get("count", 20))))
        results = []
        for _ in range(count):
            event = make_order_event()
            results.append(publish_order(event))
        get_producer().flush()
        return jsonify({"ok": True, "count": len(results), "last": results[-1]}), 201
    except Exception as exc:
        return jsonify({"ok": False, "error": str(exc)}), 500


@app.route("/api/status")
def status():
    health = {
        "kafka": False,
        "elasticsearch": False,
        "kibana": False,
    }
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, request_timeout_ms=2000)
        admin.list_topics()
        admin.close()
        health["kafka"] = True
    except Exception:
        pass

    try:
        r = requests.get(f"{ES_URL}/_cluster/health", timeout=2)
        health["elasticsearch"] = r.ok
    except Exception:
        pass

    try:
        r = requests.get(f"{KIBANA_URL}/api/status", timeout=2)
        health["kibana"] = r.ok
    except Exception:
        pass

    return jsonify(health)


@app.route("/api/dashboard")
def dashboard():
    summary = {
        "total_orders": 0,
        "completed_orders": 0,
        "failed_orders": 0,
        "total_revenue": 0,
        "total_logs": 0,
        "recent_orders": [],
        "recent_logs": [],
        "partitions": {"0": 0, "1": 0, "2": 0},
    }
    try:
        orders_resp = requests.post(
            f"{ES_URL}/orders/_search",
            json={
                "size": 12,
                "sort": [{"processed_at": {"order": "desc"}}],
                "aggs": {
                    "total_revenue": {
                        "filter": {"term": {"status": "COMPLETED"}},
                        "aggs": {"sum": {"sum": {"field": "total_amount"}}},
                    },
                    "by_status": {"terms": {"field": "status"}},
                    "by_partition": {"terms": {"field": "kafka_partition"}},
                },
            },
            timeout=3,
        )
        if orders_resp.ok:
            data = orders_resp.json()
            summary["total_orders"] = data["hits"]["total"]["value"]
            summary["recent_orders"] = [hit["_source"] for hit in data["hits"]["hits"]]
            aggs = data.get("aggregations", {})
            summary["total_revenue"] = aggs.get("total_revenue", {}).get("sum", {}).get("value", 0)
            for b in aggs.get("by_status", {}).get("buckets", []):
                if b["key"] == "COMPLETED":
                    summary["completed_orders"] = b["doc_count"]
                elif b["key"] == "FAILED":
                    summary["failed_orders"] = b["doc_count"]
            for b in aggs.get("by_partition", {}).get("buckets", []):
                summary["partitions"][str(b["key"])] = b["doc_count"]
    except Exception:
        pass

    try:
        logs_resp = requests.post(
            f"{ES_URL}/app-logs/_search",
            json={"size": 10, "sort": [{"@timestamp": {"order": "desc"}}]},
            timeout=3,
        )
        if logs_resp.ok:
            data = logs_resp.json()
            summary["total_logs"] = data["hits"]["total"]["value"]
            summary["recent_logs"] = [hit["_source"] for hit in data["hits"]["hits"]]
    except Exception:
        pass

    return jsonify(summary)


if __name__ == "__main__":
    ensure_topic()
    app.run(host="0.0.0.0", port=8000, debug=False)
