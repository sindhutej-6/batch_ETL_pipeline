CREATE TABLE IF NOT EXISTS daily_business_metrics (
    event_date DATE,
    event_type VARCHAR(50),
    total_events BIGINT,
    total_revenue DOUBLE PRECISION,
    average_order_value DOUBLE PRECISION,
    PRIMARY KEY (event_date, event_type)
);
