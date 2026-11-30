CREATE TABLE IF NOT EXISTS dwh.dim_date
(
    date_key        UInt32,
    full_date       Date,
    year            UInt16,
    quarter         UInt8,
    month           UInt8,
    month_name      String,
    week            UInt8,
    day_of_month    UInt8,
    day_of_week     UInt8,
    day_name        String,
    is_weekend      UInt8
)
ENGINE = MergeTree()
ORDER BY date_key;


CREATE TABLE IF NOT EXISTS dwh.dim_movement_type
(
    movement_type_sk    UInt8,
    movement_type_code  String,
    movement_type_name  String
)
ENGINE = MergeTree()
ORDER BY movement_type_sk;


CREATE TABLE IF NOT EXISTS dwh.dim_warehouse
(
    warehouse_sk        UInt16,
    warehouse_id        UInt32,
    warehouse_name      String,
    address             String,
    is_active           UInt8,
    load_dts            DateTime
)
ENGINE = ReplacingMergeTree(load_dts)
ORDER BY warehouse_id;


CREATE TABLE IF NOT EXISTS dwh.dim_zone
(
    zone_sk             UInt16,
    zone_id             UInt32,
    warehouse_sk        UInt16,
    zone_name           String,
    zone_type           String,
    load_dts            DateTime
)
ENGINE = ReplacingMergeTree(load_dts)
ORDER BY zone_id;


CREATE TABLE IF NOT EXISTS dwh.dim_product
(
    product_sk          UInt32,
    product_id          UInt32,
    sku                 String,
    product_name        String,
    category_id         UInt32,
    category_name       String,
    unit                String,
    is_active           UInt8,

    valid_from          DateTime,
    valid_to            DateTime,
    is_current          UInt8,

    load_dts            DateTime
)
ENGINE = MergeTree()
ORDER BY (product_id, valid_from);


CREATE TABLE IF NOT EXISTS dwh.dim_supplier
(
    supplier_sk         UInt32,
    supplier_id         UInt32,
    supplier_name       String,
    inn                 String,
    is_active           UInt8,

    valid_from          DateTime,
    valid_to            DateTime,
    is_current          UInt8,

    load_dts            DateTime
)
ENGINE = MergeTree()
ORDER BY (supplier_id, valid_from);
