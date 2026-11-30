-- ============================================================================
-- Smart Parking Streaming Pipeline - Validation & Analytical Queries
-- ============================================================================

-- 1. Live Occupancy & Cumulative Revenue Dashboard per Parking Lot
SELECT
    pl.lot_id,
    pl.lot_name,
    pl.zone,
    pl.capacity,
    ls.current_occupancy,
    ls.occupancy_pct,
    ls.occupancy_status,
    ls.total_entries,
    ls.total_exits,
    ls.cumulative_revenue_mxn,
    ls.last_event_time
FROM parking_lot_live_status AS ls
JOIN parking_lots AS pl ON pl.lot_id = ls.lot_id
ORDER BY ls.occupancy_pct DESC, ls.cumulative_revenue_mxn DESC;

-- 2. Revenue, Traffic Volume & Average Stay by Zone (GROUP BY Aggregation)
SELECT
    pl.zone,
    COUNT(*) AS total_events,
    COUNT(*) FILTER (WHERE pe.action = 'ENTRY') AS entries,
    COUNT(*) FILTER (WHERE pe.action = 'EXIT')  AS exits,
    ROUND(COALESCE(SUM(pe.effective_fee_mxn), 0), 2) AS total_revenue_mxn,
    ROUND(AVG(pe.duration_mins) FILTER (WHERE pe.action = 'EXIT'), 1) AS avg_stay_mins,
    ROUND(AVG(pe.event_latency_sec)::numeric, 2) AS avg_latency_sec
FROM parking_events AS pe
JOIN parking_lots AS pl ON pl.lot_id = pe.lot_id
GROUP BY pl.zone
ORDER BY total_revenue_mxn DESC;

-- 3. Recent 1-Minute Tumbling Window Metrics
SELECT
    pwm.lot_id,
    pl.lot_name,
    pwm.window_start,
    pwm.window_end,
    pwm.entries_count,
    pwm.exits_count,
    pwm.net_flow,
    pwm.total_revenue_mxn,
    pwm.avg_stay_mins,
    pwm.ev_events_count,
    pwm.overstay_count,
    pwm.congestion_level
FROM parking_window_metrics AS pwm
JOIN parking_lots AS pl ON pl.lot_id = pwm.lot_id
ORDER BY pwm.window_start DESC, pwm.lot_id ASC
LIMIT 15;

-- 4. Vehicle Type Revenue & Discount Breakdown (GROUP BY Aggregation)
SELECT
    vehicle_type,
    COUNT(*) AS event_count,
    COUNT(*) FILTER (WHERE action = 'EXIT') AS completed_stays,
    ROUND(COALESCE(SUM(effective_fee_mxn), 0), 2) AS total_revenue_mxn,
    ROUND(AVG(effective_fee_mxn) FILTER (WHERE action = 'EXIT'), 2) AS avg_exit_fee_mxn
FROM parking_events
GROUP BY vehicle_type
ORDER BY total_revenue_mxn DESC;

-- 5. Operational Alerts Summary & Latest 10 Alerts
SELECT
    alert_type,
    severity,
    COUNT(*) AS alert_count
FROM parking_alerts
GROUP BY alert_type, severity
ORDER BY alert_count DESC;

SELECT
    pa.lot_id,
    pl.lot_name,
    pa.alert_type,
    pa.severity,
    pa.details,
    pa.event_time
FROM parking_alerts AS pa
JOIN parking_lots AS pl ON pl.lot_id = pa.lot_id
ORDER BY pa.created_at DESC
LIMIT 10;
