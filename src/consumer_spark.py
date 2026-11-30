"""
Smart Parking PySpark Structured Streaming Consumer
=================================================
Reads JSON parking events from Apache Kafka, enforces schema and data-quality
constraints, enriches events via a stream-static join against PostgreSQL,
derives dynamic fees and stay categories, computes 1-minute tumbling window
aggregations with a 1-minute event-time watermark, and persists results to
PostgreSQL via idempotent foreachBatch JDBC upserts.
"""

import argparse
import os
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from spark_utils import SparkUtils

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def load_env_file() -> None:
    """Load .env with python-dotenv if available, otherwise parse key=value pairs directly."""
    env_path = Path(__file__).resolve().parent.parent / ".env"
    try:
        from dotenv import load_dotenv
        load_dotenv(dotenv_path=env_path)
    except ImportError:
        if env_path.is_file():
            for raw_line in env_path.read_text(encoding="utf-8").splitlines():
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


load_env_file()


def get_required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise EnvironmentError(
            f"Missing required environment variable '{name}'. "
            "Check your .env file or container environment."
        )
    return value


def build_jdbc_config() -> tuple[str, dict]:
    host = get_required_env("POSTGRES_HOST")
    port = get_required_env("POSTGRES_PORT")
    db = get_required_env("POSTGRES_DB")
    user = get_required_env("POSTGRES_USER")
    password = get_required_env("POSTGRES_PASSWORD")

    jdbc_url = f"jdbc:postgresql://{host}:{port}/{db}"
    props = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
    }
    return jdbc_url, props


def execute_jdbc_transaction(spark, jdbc_url: str, props: dict, statements: list[str]) -> None:
    """Execute one or more SQL statements atomically over Spark's JVM JDBC driver."""
    driver_manager = spark._jvm.java.sql.DriverManager
    conn = driver_manager.getConnection(jdbc_url, props["user"], props["password"])
    try:
        conn.setAutoCommit(False)
        stmt = conn.createStatement()
        try:
            for sql in statements:
                stmt.execute(sql)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            stmt.close()
    finally:
        conn.close()


def write_staging_table(df: DataFrame, jdbc_url: str, props: dict, table_name: str) -> None:
    """Write a micro-batch DataFrame to a pre-created PostgreSQL staging table."""
    (
        df.write.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table_name)
        .option("user", props["user"])
        .option("password", props["password"])
        .option("driver", props["driver"])
        .option("truncate", "true")
        .mode("overwrite")
        .save()
    )


def make_events_batch_writer(spark, jdbc_url: str, props: dict):
    """Return foreachBatch callback that persists events, upserts live lot status, and creates alerts."""

    merge_events_and_status_sql = """
        WITH inserted AS (
            INSERT INTO parking_events (
                event_id, lot_id, vehicle_plate, vehicle_type, action,
                gate_id, payment_method, duration_mins, base_fee_mxn,
                effective_fee_mxn, stay_category, event_time, event_latency_sec
            )
            SELECT
                event_id, lot_id, vehicle_plate, vehicle_type, action,
                gate_id, payment_method, duration_mins, base_fee_mxn,
                effective_fee_mxn, stay_category, event_time, event_latency_sec
            FROM stg_parking_events
            ON CONFLICT (event_id) DO NOTHING
            RETURNING lot_id, action, effective_fee_mxn, event_time
        ),
        lot_deltas AS (
            SELECT
                lot_id,
                COUNT(*) FILTER (WHERE action = 'ENTRY') AS entries_delta,
                COUNT(*) FILTER (WHERE action = 'EXIT')  AS exits_delta,
                SUM(CASE WHEN action = 'ENTRY' THEN 1 ELSE -1 END) AS net_delta,
                COALESCE(SUM(effective_fee_mxn), 0) AS revenue_delta,
                MAX(event_time) AS max_event_time
            FROM inserted
            GROUP BY lot_id
        )
        INSERT INTO parking_lot_live_status (
            lot_id, current_occupancy, occupancy_pct, occupancy_status,
            total_entries, total_exits, cumulative_revenue_mxn,
            last_event_time, updated_at
        )
        SELECT
            d.lot_id,
            GREATEST(0, LEAST(pl.capacity, d.net_delta)),
            ROUND(
                (GREATEST(0, LEAST(pl.capacity, d.net_delta))::numeric / pl.capacity) * 100.0,
                2
            ),
            CASE
                WHEN GREATEST(0, LEAST(pl.capacity, d.net_delta)) >= pl.capacity THEN 'FULL'
                WHEN (GREATEST(0, LEAST(pl.capacity, d.net_delta))::numeric / pl.capacity) >= 0.85 THEN 'NEAR_FULL'
                WHEN (GREATEST(0, LEAST(pl.capacity, d.net_delta))::numeric / pl.capacity) >= 0.60 THEN 'BUSY'
                ELSE 'AVAILABLE'
            END,
            d.entries_delta,
            d.exits_delta,
            d.revenue_delta,
            d.max_event_time,
            CURRENT_TIMESTAMP
        FROM lot_deltas AS d
        JOIN parking_lots AS pl ON pl.lot_id = d.lot_id
        ON CONFLICT (lot_id) DO UPDATE SET
            current_occupancy = GREATEST(
                0,
                LEAST(
                    (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id),
                    parking_lot_live_status.current_occupancy + (
                        EXCLUDED.total_entries - EXCLUDED.total_exits
                    )
                )
            ),
            occupancy_pct = ROUND(
                (
                    GREATEST(
                        0,
                        LEAST(
                            (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id),
                            parking_lot_live_status.current_occupancy + (
                                EXCLUDED.total_entries - EXCLUDED.total_exits
                            )
                        )
                    )::numeric
                    / (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id)
                ) * 100.0,
                2
            ),
            occupancy_status = CASE
                WHEN GREATEST(
                    0,
                    LEAST(
                        (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id),
                        parking_lot_live_status.current_occupancy + (
                            EXCLUDED.total_entries - EXCLUDED.total_exits
                        )
                    )
                ) >= (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id)
                    THEN 'FULL'
                WHEN (
                    GREATEST(
                        0,
                        LEAST(
                            (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id),
                            parking_lot_live_status.current_occupancy + (
                                EXCLUDED.total_entries - EXCLUDED.total_exits
                            )
                        )
                    )::numeric
                    / (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id)
                ) >= 0.85
                    THEN 'NEAR_FULL'
                WHEN (
                    GREATEST(
                        0,
                        LEAST(
                            (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id),
                            parking_lot_live_status.current_occupancy + (
                                EXCLUDED.total_entries - EXCLUDED.total_exits
                            )
                        )
                    )::numeric
                    / (SELECT capacity FROM parking_lots WHERE lot_id = parking_lot_live_status.lot_id)
                ) >= 0.60
                    THEN 'BUSY'
                ELSE 'AVAILABLE'
            END,
            total_entries = parking_lot_live_status.total_entries + EXCLUDED.total_entries,
            total_exits = parking_lot_live_status.total_exits + EXCLUDED.total_exits,
            cumulative_revenue_mxn = parking_lot_live_status.cumulative_revenue_mxn + EXCLUDED.cumulative_revenue_mxn,
            last_event_time = GREATEST(parking_lot_live_status.last_event_time, EXCLUDED.last_event_time),
            updated_at = CURRENT_TIMESTAMP;
    """

    overstay_alerts_sql = """
        INSERT INTO parking_alerts (alert_id, lot_id, alert_type, severity, details, event_time)
        SELECT
            'overstay-' || event_id,
            lot_id,
            'OVERSTAY',
            'WARNING',
            'Vehicle ' || vehicle_plate || ' (' || vehicle_type || ') stayed ' ||
            duration_mins || ' mins; +$50.00 MXN surcharge applied (total $' ||
            effective_fee_mxn || ' MXN).',
            event_time
        FROM stg_parking_events
        WHERE stay_category = 'OVERSTAY'
        ON CONFLICT (alert_id) DO NOTHING;
    """

    occupancy_alerts_sql = """
        INSERT INTO parking_alerts (alert_id, lot_id, alert_type, severity, details, event_time)
        SELECT
            ls.lot_id || '-' ||
                CASE WHEN ls.occupancy_status = 'FULL' THEN 'LOT_FULL' ELSE 'HIGH_OCCUPANCY' END ||
                '-' || to_char(date_trunc('minute', ls.updated_at), 'YYYYMMDDHH24MI'),
            ls.lot_id,
            CASE WHEN ls.occupancy_status = 'FULL' THEN 'LOT_FULL' ELSE 'HIGH_OCCUPANCY' END,
            CASE WHEN ls.occupancy_status = 'FULL' THEN 'CRITICAL' ELSE 'WARNING' END,
            pl.lot_name || ' reached ' || ls.current_occupancy || '/' || pl.capacity ||
            ' spots (' || ls.occupancy_pct || '% occupancy).',
            COALESCE(ls.last_event_time, ls.updated_at)
        FROM parking_lot_live_status AS ls
        JOIN parking_lots AS pl ON pl.lot_id = ls.lot_id
        WHERE ls.occupancy_status IN ('NEAR_FULL', 'FULL')
        ON CONFLICT (alert_id) DO NOTHING;
    """

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        row_count = batch_df.count()
        if row_count == 0:
            return
        write_staging_table(batch_df, jdbc_url, props, "stg_parking_events")
        execute_jdbc_transaction(
            spark,
            jdbc_url,
            props,
            [merge_events_and_status_sql, overstay_alerts_sql, occupancy_alerts_sql],
        )
        print(f"[Query A | Batch {batch_id}] Persisted {row_count} events -> parking_events, live_status, alerts", flush=True)

    return _write


def make_window_batch_writer(spark, jdbc_url: str, props: dict):
    """Return foreachBatch callback that upserts 1-minute tumbling window metrics."""

    upsert_windows_sql = """
        INSERT INTO parking_window_metrics (
            lot_id, window_start, window_end, entries_count, exits_count,
            net_flow, total_revenue_mxn, avg_fee_mxn, avg_stay_mins,
            max_stay_mins, ev_events_count, overstay_count, congestion_level,
            updated_at
        )
        SELECT
            lot_id, window_start, window_end, entries_count, exits_count,
            net_flow, total_revenue_mxn, avg_fee_mxn, avg_stay_mins,
            max_stay_mins, ev_events_count, overstay_count, congestion_level,
            CURRENT_TIMESTAMP
        FROM stg_parking_window_metrics
        ON CONFLICT (lot_id, window_start, window_end) DO UPDATE SET
            entries_count     = EXCLUDED.entries_count,
            exits_count       = EXCLUDED.exits_count,
            net_flow          = EXCLUDED.net_flow,
            total_revenue_mxn = EXCLUDED.total_revenue_mxn,
            avg_fee_mxn       = EXCLUDED.avg_fee_mxn,
            avg_stay_mins     = EXCLUDED.avg_stay_mins,
            max_stay_mins     = EXCLUDED.max_stay_mins,
            ev_events_count   = EXCLUDED.ev_events_count,
            overstay_count    = EXCLUDED.overstay_count,
            congestion_level  = EXCLUDED.congestion_level,
            updated_at        = CURRENT_TIMESTAMP;
    """

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        row_count = batch_df.count()
        if row_count == 0:
            return
        write_staging_table(batch_df, jdbc_url, props, "stg_parking_window_metrics")
        execute_jdbc_transaction(spark, jdbc_url, props, [upsert_windows_sql])
        print(f"[Query B | Batch {batch_id}] Upserted {row_count} window rows -> parking_window_metrics", flush=True)

    return _write


def build_enriched_stream(spark, kafka_bootstrap: str, topic: str, starting_offsets: str, parking_lots_df: DataFrame) -> DataFrame:
    """Ingest Kafka topic, validate schema & quality, join static lot catalog, and derive business columns."""
    event_schema = SparkUtils.generate_schema([
        ("event_id", "string"),
        ("lot_id", "string"),
        ("vehicle_plate", "string"),
        ("vehicle_type", "string"),
        ("action", "string"),
        ("gate_id", "string"),
        ("payment_method", "string"),
        ("duration_mins", "int"),
        ("base_fee_mxn", "double"),
        ("event_time", "string"),
    ])

    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        raw_kafka_df
        .select(
            F.col("timestamp").alias("kafka_ingest_ts"),
            F.from_json(F.col("value").cast("string"), event_schema).alias("data"),
        )
        .select("kafka_ingest_ts", "data.*")
        .withColumn("event_time", F.to_timestamp(F.col("event_time"), "yyyy-MM-dd'T'HH:mm:ss"))
    )

    valid_df = parsed_df.filter(
        F.col("event_id").isNotNull()
        & F.col("lot_id").isNotNull()
        & F.col("vehicle_plate").isNotNull()
        & F.col("vehicle_type").isin("SEDAN", "SUV", "EV", "MOTORCYCLE", "DISABLED")
        & F.col("action").isin("ENTRY", "EXIT")
        & F.col("gate_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("base_fee_mxn").isNotNull()
        & (F.col("base_fee_mxn") >= 0.0)
        & (
            (F.col("action") == "ENTRY")
            | (F.col("duration_mins").isNotNull() & (F.col("duration_mins") > 0))
        )
    )

    # Stream-static enrichment join with PostgreSQL parking_lots catalog
    joined_df = valid_df.join(F.broadcast(parking_lots_df), on="lot_id", how="inner")

    multiplier_expr = (
        F.when(F.col("vehicle_type") == "EV", F.lit(0.85))
        .when(F.col("vehicle_type") == "DISABLED", F.lit(0.50))
        .when(F.col("vehicle_type") == "SUV", F.lit(1.10))
        .when(F.col("vehicle_type") == "MOTORCYCLE", F.lit(0.70))
        .otherwise(F.lit(1.00))
    )

    overstay_surcharge_expr = F.when(
        (F.col("action") == "EXIT") & (F.col("duration_mins") > 240),
        F.lit(50.00),
    ).otherwise(F.lit(0.00))

    effective_fee_expr = F.when(
        F.col("action") == "ENTRY",
        F.lit(0.00),
    ).otherwise(
        F.round(F.col("base_fee_mxn") * multiplier_expr + overstay_surcharge_expr, 2)
    )

    stay_category_expr = (
        F.when(F.col("action") == "ENTRY", F.lit("ACTIVE_ENTRY"))
        .when(F.col("duration_mins") < 60, F.lit("SHORT"))
        .when(F.col("duration_mins") <= 180, F.lit("MEDIUM"))
        .when(F.col("duration_mins") <= 240, F.lit("LONG"))
        .otherwise(F.lit("OVERSTAY"))
    )

    enriched_df = (
        joined_df
        .withColumn("base_fee_mxn", F.round(F.col("base_fee_mxn"), 2).cast("decimal(10,2)"))
        .withColumn("effective_fee_mxn", effective_fee_expr.cast("decimal(10,2)"))
        .withColumn("stay_category", stay_category_expr)
        .withColumn("net_vehicle_delta", F.when(F.col("action") == "ENTRY", F.lit(1)).otherwise(F.lit(-1)))
        .withColumn(
            "event_latency_sec",
            F.round(
                F.unix_timestamp(F.col("kafka_ingest_ts")) - F.unix_timestamp(F.col("event_time")),
                3,
            ).cast("double"),
        )
    )

    return enriched_df


def build_windowed_metrics_stream(enriched_df: DataFrame) -> DataFrame:
    """Apply 1-minute event-time watermark and 1-minute tumbling window aggregations."""
    windowed_df = (
        enriched_df
        .withWatermark("event_time", "1 minute")
        .groupBy(
            F.window(F.col("event_time"), "1 minute"),
            F.col("lot_id"),
            F.col("capacity"),
        )
        .agg(
            F.sum(F.when(F.col("action") == "ENTRY", 1).otherwise(0)).cast("int").alias("entries_count"),
            F.sum(F.when(F.col("action") == "EXIT", 1).otherwise(0)).cast("int").alias("exits_count"),
            F.sum("net_vehicle_delta").cast("int").alias("net_flow"),
            F.round(F.sum("effective_fee_mxn"), 2).cast("decimal(12,2)").alias("total_revenue_mxn"),
            F.round(
                F.avg(F.when(F.col("action") == "EXIT", F.col("effective_fee_mxn"))),
                2,
            ).cast("decimal(10,2)").alias("avg_fee_mxn"),
            F.round(
                F.avg(F.when(F.col("action") == "EXIT", F.col("duration_mins"))),
                2,
            ).cast("decimal(8,2)").alias("avg_stay_mins"),
            F.max(F.when(F.col("action") == "EXIT", F.col("duration_mins"))).cast("int").alias("max_stay_mins"),
            F.sum(F.when(F.col("vehicle_type") == "EV", 1).otherwise(0)).cast("int").alias("ev_events_count"),
            F.sum(F.when(F.col("stay_category") == "OVERSTAY", 1).otherwise(0)).cast("int").alias("overstay_count"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .withColumn(
            "congestion_level",
            F.when((F.col("entries_count") / F.col("capacity")) >= 0.25, F.lit("CRITICAL"))
            .when((F.col("entries_count") / F.col("capacity")) >= 0.15, F.lit("HIGH"))
            .when((F.col("entries_count") / F.col("capacity")) >= 0.08, F.lit("MODERATE"))
            .otherwise(F.lit("LOW")),
        )
        .drop("window", "capacity")
    )
    return windowed_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="PySpark Structured Streaming consumer for Smart Parking events."
    )
    parser.add_argument(
        "--starting-offsets",
        choices=["latest", "earliest"],
        default="latest",
        help="Kafka startingOffsets when no checkpoint exists (default: latest).",
    )
    parser.add_argument(
        "--clean-checkpoints",
        action="store_true",
        help="Delete existing checkpoint directories before starting queries.",
    )
    parser.add_argument(
        "--trigger-events",
        default="5 seconds",
        help="ProcessingTime trigger interval for Query A (default: '5 seconds').",
    )
    parser.add_argument(
        "--trigger-windows",
        default="10 seconds",
        help="ProcessingTime trigger interval for Query B (default: '10 seconds').",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    kafka_bootstrap = get_required_env("KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic = get_required_env("KAFKA_TOPIC")
    spark_master = os.getenv("SPARK_MASTER", "local[*]")
    kafka_package = os.getenv(
        "SPARK_KAFKA_PACKAGE",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3",
    )
    postgres_jar = os.getenv(
        "SPARK_POSTGRES_JAR",
        "/opt/spark/work-dir/jars/postgresql-42.7.13.jar",
    )
    checkpoint_root = Path(os.getenv("SPARK_CHECKPOINT_DIR", "/opt/spark/work-dir/checkpoints"))

    events_ckpt = checkpoint_root / "parking_events"
    windows_ckpt = checkpoint_root / "parking_windows"

    if args.clean_checkpoints:
        for ckpt in (events_ckpt, windows_ckpt):
            if ckpt.exists():
                shutil.rmtree(ckpt)

    events_ckpt.mkdir(parents=True, exist_ok=True)
    windows_ckpt.mkdir(parents=True, exist_ok=True)

    spark_jars = postgres_jar if Path(postgres_jar).is_file() else None
    packages = [kafka_package]
    if spark_jars is None:
        packages.append("org.postgresql:postgresql:42.7.4")

    su = SparkUtils(
        app_name="SmartParkingStreamingPipeline",
        master_url=spark_master,
        spark_jars=spark_jars,
        spark_packages=",".join(packages),
    )
    spark = su.spark
    spark.sparkContext.setLogLevel("WARN")

    jdbc_url, jdbc_props = build_jdbc_config()

    # Load static dimension table from PostgreSQL
    parking_lots_df = (
        spark.read.jdbc(url=jdbc_url, table="parking_lots", properties=jdbc_props)
        .select("lot_id", "lot_name", "zone", "capacity", "base_hourly_rate_mxn")
        .cache()
    )

    print("=" * 72)
    print("Smart Parking Spark Structured Streaming Consumer")
    print(f"  Kafka Bootstrap : {kafka_bootstrap} | Topic: {kafka_topic}")
    print(f"  PostgreSQL JDBC : {jdbc_url}")
    print(f"  Lots Loaded     : {parking_lots_df.count()}")
    print(f"  Starting Offsets: {args.starting_offsets}")
    print("=" * 72)

    enriched_df = build_enriched_stream(
        spark=spark,
        kafka_bootstrap=kafka_bootstrap,
        topic=kafka_topic,
        starting_offsets=args.starting_offsets,
        parking_lots_df=parking_lots_df,
    )

    events_sink_df = enriched_df.select(
        "event_id",
        "lot_id",
        "vehicle_plate",
        "vehicle_type",
        "action",
        "gate_id",
        "payment_method",
        "duration_mins",
        "base_fee_mxn",
        "effective_fee_mxn",
        "stay_category",
        "event_time",
        "event_latency_sec",
    )

    windowed_sink_df = build_windowed_metrics_stream(enriched_df)

    query_events = (
        events_sink_df.writeStream
        .queryName("parking_events_and_status_sink")
        .outputMode("append")
        .trigger(processingTime=args.trigger_events)
        .option("checkpointLocation", str(events_ckpt))
        .foreachBatch(make_events_batch_writer(spark, jdbc_url, jdbc_props))
        .start()
    )

    query_windows = (
        windowed_sink_df.writeStream
        .queryName("parking_window_metrics_sink")
        .outputMode("update")
        .trigger(processingTime=args.trigger_windows)
        .option("checkpointLocation", str(windows_ckpt))
        .foreachBatch(make_window_batch_writer(spark, jdbc_url, jdbc_props))
        .start()
    )

    print("Streaming queries active (Ctrl+C to stop)...")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping streaming queries...")
    finally:
        for q in (query_events, query_windows):
            if q.isActive:
                q.stop()
        spark.stop()
        print("Spark session stopped cleanly.")


if __name__ == "__main__":
    main()
