-- Control tables used by infa2dbx. Run once per catalog: replace ${catalog}.
CREATE SCHEMA IF NOT EXISTS ${catalog}.ctl;

CREATE TABLE IF NOT EXISTS ${catalog}.ctl.run_audit (
  run_id STRING, workflow STRING, task STRING, status STRING,
  start_ts TIMESTAMP, end_ts TIMESTAMP,
  src_rows_json STRING, tgt_rows_json STRING,
  src_success_rows BIGINT, tgt_success_rows BIGINT, rejected_rows BIGINT,
  message STRING
) USING DELTA;

-- NOTE: value is stored as STRING. For MAX/MIN comparison of dates, persist ISO format
-- (yyyy-MM-dd HH:mm:ss) so string ordering equals chronological ordering.
CREATE TABLE IF NOT EXISTS ${catalog}.ctl.watermark (
  workflow STRING, session STRING, name STRING, value STRING, run_id STRING, updated_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${catalog}.ctl.param_values (
  run_id STRING, workflow STRING, scope STRING, name STRING, value STRING, captured_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ${catalog}.ctl.recon_results (
  run_id STRING, workflow STRING, target STRING, level STRING, check_name STRING,
  legacy_value STRING, new_value STRING, passed BOOLEAN, detail STRING, checked_ts TIMESTAMP
) USING DELTA;
