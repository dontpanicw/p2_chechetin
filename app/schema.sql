CREATE TABLE IF NOT EXISTS events (
    event_id varchar(80) PRIMARY KEY,
    sensor_id varchar(80) NOT NULL,
    event_time timestamptz NOT NULL,
    value numeric NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    processed_at timestamptz
);
CREATE INDEX IF NOT EXISTS events_pending
    ON events (received_at, event_id) WHERE processed_at IS NULL;

CREATE TABLE IF NOT EXISTS live_metrics (
    event_date date NOT NULL,
    sensor_id varchar(80) NOT NULL,
    event_count bigint NOT NULL,
    total numeric NOT NULL,
    min_value numeric NOT NULL,
    max_value numeric NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (event_date, sensor_id)
);

CREATE TABLE IF NOT EXISTS daily_reports (
    event_date date NOT NULL,
    sensor_id varchar(80) NOT NULL,
    event_count bigint NOT NULL,
    total numeric NOT NULL,
    min_value numeric NOT NULL,
    max_value numeric NOT NULL,
    revision bigint NOT NULL DEFAULT 1,
    refreshed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (event_date, sensor_id)
);
