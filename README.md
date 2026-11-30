# Smart Parking Occupancy & Dynamic Revenue Analytics

**Big Data Engineering — Final Project Part II (ITESO, Autumn 2026)**
**Author:** Angel Uriel Piña Aguilar (`751846`)

Real-time stream processing pipeline built with **Apache Kafka**, **Apache Spark Structured Streaming**, and **PostgreSQL**. A stateful Python producer simulates live vehicle entries and exits across five Guadalajara smart parking lots, Spark validates, enriches, and aggregates events using 1-minute event-time watermarks and tumbling windows, and PostgreSQL persists both raw enriched events and upserted live/windowed metrics via `foreachBatch` JDBC transactions.

---

## Architecture

![Smart Parking Streaming Architecture](docs/architecture.png)

1. **Producer (`src/producer.py`)**: Stateful `kafka-python` simulator emitting coherent `ENTRY` and `EXIT` JSON events keyed by `lot_id` to Kafka topic `smart-parking-events` (3 partitions), including rush-hour occupancy waves and ~3% controlled malformed events.
2. **Message Broker (Apache Kafka + Zookeeper)**: Decouples ingestion and preserves per-lot ordering across 3 partitions.
3. **Stream Processor (`src/consumer_spark.py` + `src/spark_utils.py`)**:
   - Enforces explicit JSON schema and filters malformed records.
   - Enriches events via a broadcast **stream-static join** with `parking_lots` loaded from PostgreSQL.
   - Computes dynamic vehicle-type fees (`EV -15%`, `DISABLED -50%`, `SUV +10%`, `MOTORCYCLE -30%`), `OVERSTAY` surcharges (`+$50 MXN` for stays `> 240 mins`), stay categories, and ingestion latency.
   - Runs **two concurrent streaming queries** with checkpoints:
     - **Query A (`append`)**: `foreachBatch` JDBC staging + atomic `INSERT ... ON CONFLICT` upsert for `parking_events`, `parking_lot_live_status`, and `parking_alerts`.
     - **Query B (`update`)**: 1-minute event-time watermark + 1-minute tumbling window aggregations upserted into `parking_window_metrics`.
4. **Persistence Layer (PostgreSQL)**: 5 relational tables (`parking_lots`, `parking_events`, `parking_lot_live_status`, `parking_window_metrics`, `parking_alerts`) with foreign keys, `CHECK` constraints, indexes, and idempotent `ON CONFLICT DO UPDATE` upserts.

---

## Quick Start (Reusing Existing Course Docker Containers)

### 1. Configure Environment Variables

```bash
cp .env.example .env
# Edit .env with your PostgreSQL credentials
```

### 2. Start the 4 Existing Containers

```bash
docker start kafka-zookeeper-1 kafka-kafka-1 postgres-iteso spark-cluster-spark-notebook-1
```

### 3. Initialize PostgreSQL Database & Schema

```bash
docker exec postgres-iteso psql -U postgres -c "CREATE DATABASE smart_parking;"
docker exec -i postgres-iteso psql -U postgres -d smart_parking < sql/schema.sql
```

### 4. Create the Kafka Topic (3 Partitions)

```bash
docker exec kafka-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --create --if-not-exists \
  --zookeeper zookeeper:2181 \
  --replication-factor 1 --partitions 3 \
  --topic smart-parking-events
```

### 5. Sync Project Files into the Spark Container

```bash
./scripts/sync_to_spark.sh
```

### 6. Run the Spark Structured Streaming Consumer (Terminal 1)

```bash
docker exec -it spark-cluster-spark-notebook-1 python3 \
  /opt/spark/work-dir/proyecto_2/src/consumer_spark.py \
  --starting-offsets earliest \
  --clean-checkpoints
```

### 7. Run the Kafka Producer (Terminal 2)

```bash
docker exec -it spark-cluster-spark-notebook-1 python3 /opt/spark/work-dir/proyecto_2/src/producer.py \
  --broker kafka:9093 \
  --topic smart-parking-events \
  --delay-min 0.4 \
  --delay-max 1.0
```

### 8. Validate Persistence in PostgreSQL (Terminal 3)

```bash
docker exec -i postgres-iteso psql -U postgres -d smart_parking < sql/validation_queries.sql
```

*(An optional standalone `docker-compose.yml` is also included for running the stack from scratch on a clean host.)*

---

## Project Structure

```text
.
├── docker-compose.yml          # Optional standalone stack definition
├── docker/spark/Dockerfile     # Optional standalone Spark image extending spark-base:latest
├── .env.example                # Environment variable template (no secrets)
├── jars/postgresql-42.7.13.jar # PostgreSQL JDBC driver
├── scripts/sync_to_spark.sh    # Syncs code/jars/env into spark-cluster-spark-notebook-1
├── sql/
│   ├── schema.sql              # Relational schema, constraints, staging tables & seed data
│   └── validation_queries.sql  # Analytical GROUP BY & JOIN validation queries
├── src/
│   ├── spark_utils.py          # Reusable SparkSession & schema builder utility
│   ├── producer.py             # Stateful Smart Parking Kafka producer
│   └── consumer_spark.py       # PySpark Structured Streaming pipeline
└── docs/
    ├── architecture.png        # High-level architecture diagram
    ├── generate_diagram.py     # Script to render architecture.png
    └── screenshots/            # Live execution & PostgreSQL validation evidence
```
