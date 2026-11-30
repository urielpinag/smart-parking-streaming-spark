# Deliverable 2 — Streaming Exam Demo Runbook (~20 min)

> **Important Rule:** No live coding during the recording. Everything is already built and verified. Open 3 terminals side-by-side and follow this sequence.

---

## 0. Pre-Flight Check (Before Recording)

```bash
cd /Users/ur/Library/CloudStorage/OneDrive-ITESO/PDM/big_data_iteso/proyecto_2
docker start kafka-zookeeper-1 kafka-kafka-1 postgres-iteso spark-cluster-spark-notebook-1
./scripts/sync_to_spark.sh
```

Optional reset for a clean demo start:

```bash
docker exec postgres-iteso psql -U postgres -d smart_parking -c "
TRUNCATE parking_events, parking_window_metrics, parking_alerts, stg_parking_events, stg_parking_window_metrics;
UPDATE parking_lot_live_status
SET current_occupancy = 0, occupancy_pct = 0.00, occupancy_status = 'AVAILABLE',
    total_entries = 0, total_exits = 0, cumulative_revenue_mxn = 0.00, last_event_time = NULL;
"
```

---

## 1. Architecture & Code Walkthrough (0:00 – 4:00)

1. Show `README.md` / `docs/architecture.png` and briefly explain:
   - Domain: Smart Parking Occupancy & Dynamic Revenue Analytics (5 Guadalajara lots).
   - Why Spark Structured Streaming + PostgreSQL (ACID, constraints, upserts).
   - Credential management via `.env` (show `.env.example`, never `.env`).
2. Briefly walk through `src/producer.py`, `src/consumer_spark.py`, and `sql/schema.sql` (no editing).

---

## 2. Start the Spark Structured Streaming Consumer (4:00 – 7:00)

**Terminal 1 (Consumer):**

```bash
docker exec -it spark-cluster-spark-notebook-1 python3 \
  /opt/spark/work-dir/proyecto_2/src/consumer_spark.py \
  --starting-offsets latest \
  --clean-checkpoints
```

Wait until you see:
`Streaming queries active (Ctrl+C to stop)...`

---

## 3. Start the Kafka Producer in Parallel (7:00 – 12:00)

**Terminal 2 (Producer):**

```bash
docker exec -it spark-cluster-spark-notebook-1 python3 /opt/spark/work-dir/proyecto_2/src/producer.py \
  --broker kafka:9093 \
  --topic smart-parking-events \
  --delay-min 0.35 \
  --delay-max 0.85
```

Point out in real time:
- Messages keyed by `lot_id` (`LOT-01`..`LOT-05`) going into `smart-parking-events`.
- Coherent `ENTRY` and `EXIT` pairs for the same `vehicle_plate`.
- Occasional `[MALFORMED]` events intentionally injected (~3%) and safely filtered by Spark.
- In **Terminal 1**, show `[Query A | Batch X]` and `[Query B | Batch Y]` firing every 5s / 10s.

---

## 4. Live PostgreSQL Validation & Real-Time Upserts (12:00 – 18:00)

**Terminal 3 (PostgreSQL Live Queries):**

1. Watch live occupancy & revenue update in real time:

```bash
docker exec postgres-iteso psql -U postgres -d smart_parking -c "
SELECT pl.lot_id, pl.lot_name, pl.capacity, ls.current_occupancy,
       ls.occupancy_pct, ls.occupancy_status, ls.total_entries,
       ls.total_exits, ls.cumulative_revenue_mxn
FROM parking_lot_live_status ls
JOIN parking_lots pl ON pl.lot_id = ls.lot_id
ORDER BY ls.occupancy_pct DESC;
"
```

Re-run this query 15 seconds later to demonstrate **live `ON CONFLICT DO UPDATE` upserts** changing occupancy, percentages, statuses (`BUSY` → `NEAR_FULL` → `FULL`), and revenue.

2. Show 1-minute tumbling window aggregations:

```bash
docker exec postgres-iteso psql -U postgres -d smart_parking -c "
SELECT lot_id, window_start, entries_count, exits_count, net_flow,
       total_revenue_mxn, avg_stay_mins, congestion_level
FROM parking_window_metrics
ORDER BY window_start DESC, lot_id
LIMIT 10;
"
```

3. Show operational alerts (`OVERSTAY`, `HIGH_OCCUPANCY`, `LOT_FULL`):

```bash
docker exec postgres-iteso psql -U postgres -d smart_parking -c "
SELECT lot_id, alert_type, severity, details, event_time
FROM parking_alerts
ORDER BY created_at DESC
LIMIT 8;
"
```

4. Run the full `GROUP BY` analytical suite:

```bash
docker exec -i postgres-iteso psql -U postgres -d smart_parking < sql/validation_queries.sql
```

---

## 5. Wrap-Up & Clean Shutdown (18:00 – 20:00)

1. Press `Ctrl+C` in **Terminal 2** (Producer) and **Terminal 1** (Spark Consumer) to show graceful shutdown.
2. Summarize how checkpoints + `ON CONFLICT` upserts guarantee fault-tolerant, idempotent persistence.
