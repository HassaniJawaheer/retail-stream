CREATE TABLE order_analytics_run (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    run_id UUID NOT NULL UNIQUE,
    configuration JSONB NOT NULL,
    last_batch BIGINT NOT NULL DEFAULT -1
);

CREATE TABLE order_window_metrics (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    event_type TEXT NOT NULL,
    reason TEXT NOT NULL,
    event_count BIGINT NOT NULL CHECK (event_count >= 0),
    amount_cents NUMERIC(38,0) NOT NULL,
    PRIMARY KEY (window_start, event_type, reason)
);
