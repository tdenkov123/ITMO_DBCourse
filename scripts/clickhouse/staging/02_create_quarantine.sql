CREATE TABLE IF NOT EXISTS staging.quarantine
(
    quarantine_id       UUID DEFAULT generateUUIDv4(),
    batch_id            String,
    source_table        String,
    source_pk           String,
    reason_code         String,
    reason_message      String,
    record_payload      String,
    extracted_at        DateTime,
    created_at          DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (batch_id, source_table, created_at);


CREATE TABLE IF NOT EXISTS staging.etl_batch_log
(
    batch_id            String,
    mode                String,
    started_at          DateTime,
    finished_at         Nullable(DateTime),
    status              String,
    rows_read           UInt64 DEFAULT 0,
    rows_loaded         UInt64 DEFAULT 0,
    rows_rejected       UInt64 DEFAULT 0,
    error_message       Nullable(String)
)
ENGINE = MergeTree()
ORDER BY (started_at, batch_id);
