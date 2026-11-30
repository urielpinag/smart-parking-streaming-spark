-- ============================================================================
-- Smart Parking Occupancy & Dynamic Revenue Analytics - PostgreSQL Schema
-- ============================================================================

-- 1. Dimension / Catalog Table: Parking Lots
CREATE TABLE IF NOT EXISTS parking_lots (
    lot_id              VARCHAR(20) PRIMARY KEY,
    lot_name            VARCHAR(100) NOT NULL,
    zone                VARCHAR(60)  NOT NULL,
    capacity            INTEGER      NOT NULL CHECK (capacity > 0),
    base_hourly_rate_mxn NUMERIC(8,2) NOT NULL CHECK (base_hourly_rate_mxn > 0),
    created_at          TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 2. Fact Table: Enriched Parking Events
CREATE TABLE IF NOT EXISTS parking_events (
    event_id            VARCHAR(64)  PRIMARY KEY,
    lot_id              VARCHAR(20)  NOT NULL REFERENCES parking_lots(lot_id),
    vehicle_plate       VARCHAR(20)  NOT NULL,
    vehicle_type        VARCHAR(20)  NOT NULL CHECK (vehicle_type IN ('SEDAN', 'SUV', 'EV', 'MOTORCYCLE', 'DISABLED')),
    action              VARCHAR(10)  NOT NULL CHECK (action IN ('ENTRY', 'EXIT')),
    gate_id             VARCHAR(20)  NOT NULL,
    payment_method      VARCHAR(20),
    duration_mins       INTEGER      CHECK (duration_mins IS NULL OR duration_mins >= 0),
    base_fee_mxn        NUMERIC(10,2) NOT NULL CHECK (base_fee_mxn >= 0),
    effective_fee_mxn   NUMERIC(10,2) NOT NULL CHECK (effective_fee_mxn >= 0),
    stay_category       VARCHAR(20)  NOT NULL,
    event_time          TIMESTAMP    NOT NULL,
    event_latency_sec   DOUBLE PRECISION,
    ingested_at         TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. Live State Table: Real-Time Occupancy & Cumulative Revenue per Lot (Upsert)
CREATE TABLE IF NOT EXISTS parking_lot_live_status (
    lot_id                  VARCHAR(20) PRIMARY KEY REFERENCES parking_lots(lot_id),
    current_occupancy       INTEGER     NOT NULL DEFAULT 0 CHECK (current_occupancy >= 0),
    occupancy_pct           NUMERIC(5,2) NOT NULL DEFAULT 0.00 CHECK (occupancy_pct >= 0),
    occupancy_status        VARCHAR(20) NOT NULL DEFAULT 'AVAILABLE'
                                CHECK (occupancy_status IN ('AVAILABLE', 'BUSY', 'NEAR_FULL', 'FULL')),
    total_entries           INTEGER     NOT NULL DEFAULT 0 CHECK (total_entries >= 0),
    total_exits             INTEGER     NOT NULL DEFAULT 0 CHECK (total_exits >= 0),
    cumulative_revenue_mxn  NUMERIC(12,2) NOT NULL DEFAULT 0.00 CHECK (cumulative_revenue_mxn >= 0),
    last_event_time         TIMESTAMP,
    updated_at              TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 4. Windowed Aggregation Table: 1-Minute Tumbling Window Metrics (Upsert)
CREATE TABLE IF NOT EXISTS parking_window_metrics (
    lot_id              VARCHAR(20)  NOT NULL REFERENCES parking_lots(lot_id),
    window_start        TIMESTAMP    NOT NULL,
    window_end          TIMESTAMP    NOT NULL,
    entries_count       INTEGER      NOT NULL CHECK (entries_count >= 0),
    exits_count         INTEGER      NOT NULL CHECK (exits_count >= 0),
    net_flow            INTEGER      NOT NULL,
    total_revenue_mxn   NUMERIC(12,2) NOT NULL CHECK (total_revenue_mxn >= 0),
    avg_fee_mxn         NUMERIC(10,2),
    avg_stay_mins       NUMERIC(8,2),
    max_stay_mins       INTEGER,
    ev_events_count     INTEGER      NOT NULL DEFAULT 0 CHECK (ev_events_count >= 0),
    overstay_count      INTEGER      NOT NULL DEFAULT 0 CHECK (overstay_count >= 0),
    congestion_level    VARCHAR(20)  NOT NULL CHECK (congestion_level IN ('LOW', 'MODERATE', 'HIGH', 'CRITICAL')),
    updated_at          TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (lot_id, window_start, window_end)
);

-- 5. Operational Alerts Table: High Occupancy, Full Lot & Overstay Alerts
CREATE TABLE IF NOT EXISTS parking_alerts (
    alert_id            VARCHAR(96) PRIMARY KEY,
    lot_id              VARCHAR(20) NOT NULL REFERENCES parking_lots(lot_id),
    alert_type          VARCHAR(30) NOT NULL CHECK (alert_type IN ('HIGH_OCCUPANCY', 'LOT_FULL', 'OVERSTAY')),
    severity            VARCHAR(10) NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    details             TEXT        NOT NULL,
    event_time          TIMESTAMP   NOT NULL,
    created_at          TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- Staging Tables for Idempotent Spark JDBC foreachBatch Upserts
-- ============================================================================

CREATE TABLE IF NOT EXISTS stg_parking_events (
    event_id            VARCHAR(64),
    lot_id              VARCHAR(20),
    vehicle_plate       VARCHAR(20),
    vehicle_type        VARCHAR(20),
    action              VARCHAR(10),
    gate_id             VARCHAR(20),
    payment_method      VARCHAR(20),
    duration_mins       INTEGER,
    base_fee_mxn        NUMERIC(10,2),
    effective_fee_mxn   NUMERIC(10,2),
    stay_category       VARCHAR(20),
    event_time          TIMESTAMP,
    event_latency_sec   DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS stg_parking_window_metrics (
    lot_id              VARCHAR(20),
    window_start        TIMESTAMP,
    window_end          TIMESTAMP,
    entries_count       INTEGER,
    exits_count         INTEGER,
    net_flow            INTEGER,
    total_revenue_mxn   NUMERIC(12,2),
    avg_fee_mxn         NUMERIC(10,2),
    avg_stay_mins       NUMERIC(8,2),
    max_stay_mins       INTEGER,
    ev_events_count     INTEGER,
    overstay_count      INTEGER,
    congestion_level    VARCHAR(20)
);

-- ============================================================================
-- Indexes for Analytical Queries
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_parking_events_lot_time
    ON parking_events (lot_id, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_parking_window_metrics_start
    ON parking_window_metrics (window_start DESC);

CREATE INDEX IF NOT EXISTS idx_parking_alerts_created
    ON parking_alerts (created_at DESC);

-- ============================================================================
-- Seed Catalog Data (5 Guadalajara Smart Parking Zones)
-- ============================================================================

INSERT INTO parking_lots (lot_id, lot_name, zone, capacity, base_hourly_rate_mxn)
VALUES
    ('LOT-01', 'Centro Historico Express', 'Downtown',       22, 28.00),
    ('LOT-02', 'Andares Smart Deck',       'Zapopan',        25, 45.00),
    ('LOT-03', 'Aeropuerto GDL FastPark',  'Airport',        30, 55.00),
    ('LOT-04', 'ITESO Campus Sur',         'Periferico Sur', 18, 20.00),
    ('LOT-05', 'Expo Guadalajara Hub',     'Expo District',  24, 35.00)
ON CONFLICT (lot_id) DO NOTHING;

INSERT INTO parking_lot_live_status (lot_id, current_occupancy, occupancy_pct, occupancy_status)
SELECT lot_id, 0, 0.00, 'AVAILABLE'
FROM parking_lots
ON CONFLICT (lot_id) DO NOTHING;
