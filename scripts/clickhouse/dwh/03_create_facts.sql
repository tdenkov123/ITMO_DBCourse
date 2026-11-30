CREATE TABLE IF NOT EXISTS dwh.fact_stock_movements
(
    movement_dt         DateTime,
    date_key            UInt32,

    product_sk          UInt32,
    zone_sk             UInt16,
    warehouse_sk        UInt16,
    supplier_sk         UInt32,
    movement_type_sk    UInt8,

    quantity            Decimal(15, 3),
    amount              Decimal(15, 2),

    source_movement_id  UInt64,
    load_dts            DateTime
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(movement_dt)
ORDER BY (date_key, product_sk, zone_sk, movement_dt)
SETTINGS index_granularity = 8192;



CREATE TABLE IF NOT EXISTS dwh.fact_stock_balances_daily
(
    balance_date        Date,
    product_sk          UInt32,
    zone_sk             UInt16,
    warehouse_sk        UInt16,

    quantity            Decimal(15, 3),

    load_dts            DateTime
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(balance_date)
ORDER BY (balance_date, product_sk, zone_sk)
SETTINGS index_granularity = 8192;
