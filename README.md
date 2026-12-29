# ShopStream — End-to-End Kafka + Elasticsearch + Kibana Demo

A lightweight e-commerce order pipeline designed to show **why** and **how** Kafka, Elasticsearch, and Kibana work together in real projects.

## Architecture

```text
Browser (http://localhost:8000)
   │  places order
   ▼
shopstream-web (Producer - shopstream/app.py)
   │  publishes JSON event (key = city)
   ▼
Apache Kafka (topic: "orders", 3 partitions)
   │  streams asynchronously
   ▼
order-worker (Consumer - shopstream/consumer.py, group: "order-processor-group")
   │  processes order & writes structured docs + logs
   ▼
Elasticsearch (indices: "orders" & "app-logs", http://localhost:9200)
   │  indexed for fast search & aggregations
   ▼
Kibana (http://localhost:5601)
   Data Views: "ShopStream Orders" & "ShopStream Logs"
```

## Access URLs

| Service | URL | Purpose |
|---|---|---|
| **ShopStream Web App** | http://localhost:8000 | Place orders, burst 20 orders, watch live pipeline |
| **Kibana Discover** | http://localhost:5601/app/discover | Search/filter orders & ERROR logs |
| **Kibana Dev Tools** | http://localhost:5601/app/dev_tools#/console | Run Elasticsearch queries directly |
| **Elasticsearch API** | http://localhost:9200/orders/_search?pretty | Raw JSON stored in ES |
| **Kafka Broker** | `localhost:9092` (host) / `kafka:29092` (Docker) | Event streaming broker |

## Start / Stop

```bash
git clone https://github.com/jeet2510/shopstream-kafka-elk-demo.git
cd shopstream-kafka-elk-demo

docker compose up -d       # Start everything
docker compose ps          # Check container status
docker logs -f order-worker # Watch live Kafka consumer processing
docker compose down        # Stop everything (keeps data)
docker compose down -v     # Stop everything & wipe data
```

## 4 Best Practicals to Understand the Stack

### 1. Watch Kafka Partitions & Keys
On http://localhost:8000, place 3 orders with **City = Mumbai** and 3 with **City = Delhi**.
Notice the toast message (`partition=..., offset=...`) — **same city always lands on the same partition** because `city` is used as the Kafka message key.

### 2. Proof That Kafka Never Loses Orders (Decoupling!)
This is the #1 reason real projects use Kafka:
```bash
# 1. Stop the consumer worker (simulate a service crash)
docker compose stop order-worker

# 2. Place 5 orders on http://localhost:8000
#    Notice the web app STILL succeeds immediately!
#    The "Live View" (Elasticsearch) does NOT update yet.

# 3. Check consumer lag inside Kafka
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --describe --group order-processor-group \
  --bootstrap-server localhost:9092

# 4. Restart the worker and watch it catch up all 5 orders automatically!
docker compose start order-worker
docker logs -f order-worker
```

### 3. Debug Failed Payments in Kibana
1. On http://localhost:8000, check **"Simulate payment failure"** and place an order.
2. Open **http://localhost:5601/app/discover**.
3. Pick **ShopStream Logs** from the data view dropdown.
4. Type `level: "ERROR"` in the search bar to isolate failed transactions instantly.

### 4. Query Business Analytics in Kibana Dev Tools
Open **http://localhost:5601/app/dev_tools#/console** and run:
```http
GET /orders/_search
{
  "size": 0,
  "aggs": {
    "revenue_by_city": {
      "terms": { "field": "city" },
      "aggs": {
        "total": { "sum": { "field": "total_amount" } }
      }
    }
  }
}
```
