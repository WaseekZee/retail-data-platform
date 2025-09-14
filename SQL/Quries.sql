CREATE TABLE IF NOT EXISTS sales_stream (
    event_time     TIMESTAMP,
    store_id       TEXT,
    product_id     TEXT,
    product_name   TEXT,
    unit_price     DOUBLE PRECISION,
    quantity       INT,
    currency       TEXT,
    transaction_id TEXT,
    channel        TEXT,
    total_amount   DOUBLE PRECISION,
    event_ts       TIMESTAMP
);


-- 1) State table to track your last loaded watermark (incremental)
CREATE TABLE IF NOT EXISTS etl_state (
  pipeline TEXT PRIMARY KEY,
  last_max_event_ts TIMESTAMP
);
INSERT INTO etl_state (pipeline, last_max_event_ts)
VALUES ('batch_fact_sales','1970-01-01')
ON CONFLICT (pipeline) DO NOTHING;

-- 2) Partitioned FACT (monthly by event_date)
--    Keep it simple (you already store product_name in the event)
CREATE TABLE IF NOT EXISTS fact_sales (
  event_time     TIMESTAMP NOT NULL,
  event_date     DATE NOT NULL,
  store_id       TEXT,
  product_id     TEXT,
  product_name   TEXT,
  unit_price     DOUBLE PRECISION,
  quantity       INT,
  currency       TEXT,
  transaction_id TEXT PRIMARY KEY,
  channel        TEXT,
  total_amount   DOUBLE PRECISION
) PARTITION BY RANGE (event_date);

-- A default partition so everything still works even if a month isn’t created yet
CREATE TABLE IF NOT EXISTS fact_sales_default
  PARTITION OF fact_sales DEFAULT;

-- (Optional) Create the current month partition explicitly for faster inserts
-- Adjust month as needed
CREATE TABLE IF NOT EXISTS fact_sales_2025_09
  PARTITION OF fact_sales
  FOR VALUES FROM ('2025-09-01') TO ('2025-10-01');

-- Helpful index for date filtering
CREATE INDEX IF NOT EXISTS idx_fact_sales_event_date ON fact_sales_default(event_date);
