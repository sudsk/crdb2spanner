-- Performance test source: one table, ~300 bytes a row, a mix of the common types.
-- Run as root on the CockroachDB cluster. The migration user gets the same grants as in the runbook (A1).
CREATE DATABASE IF NOT EXISTS perf;
USE perf;
CREATE TABLE IF NOT EXISTS items (
  id          UUID NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,  -- random key: spreads writes in Spanner
  seq         INT8 NOT NULL,                                       -- dense counter, used to pick rows to update
  customer    STRING NOT NULL,
  status      STRING NOT NULL,
  amount      DECIMAL(12,2) NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  attrs       JSONB,
  note        STRING,
  INDEX items_seq_idx (seq),
  INDEX items_customer_idx (customer)
);
GRANT CONNECT ON DATABASE perf TO c2s_migrator;
GRANT USAGE ON SCHEMA public TO c2s_migrator;
GRANT SELECT, CHANGEFEED ON TABLE public.* TO c2s_migrator;
