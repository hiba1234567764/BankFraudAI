CREATE TABLE transactions (
  tx_id text PRIMARY KEY, account_token text NOT NULL, event_time text NOT NULL,
  amount double precision NOT NULL, currency text NOT NULL, channel text NOT NULL,
  country text NOT NULL, avg_amount double precision NOT NULL,
  tx_count_1h integer NOT NULL, distance_km double precision NOT NULL,
  new_device integer NOT NULL, is_international integer NOT NULL,
  is_fraud integer
);
CREATE TABLE scores (
  tx_id text PRIMARY KEY, event_time timestamptz NOT NULL, scored_at timestamptz NOT NULL,
  amount double precision NOT NULL, channel text NOT NULL, country text NOT NULL,
  score double precision NOT NULL, alert integer NOT NULL, model_version text NOT NULL
);
CREATE TABLE pipeline_runs (run_id text PRIMARY KEY, processed_at timestamptz NOT NULL DEFAULT now(),
  mode text, received bigint, valid bigint, rejected bigint, duplicate_rows bigint, duration_seconds double precision);
CREATE OR REPLACE VIEW fraud_cube AS SELECT date_trunc('hour',event_time) AS hour, channel, country,
 count(*) AS transactions, sum(alert) AS alerts, sum(amount) AS volume,
 sum(CASE WHEN alert=1 THEN amount ELSE 0 END) AS amount_at_risk
 FROM scores GROUP BY 1,2,3;
