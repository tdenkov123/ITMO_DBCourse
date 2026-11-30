CREATE DATABASE IF NOT EXISTS staging;


CREATE TABLE IF NOT EXISTS staging.categories
(
    category_id         UInt32,
    name                String,
    parent_id           Nullable(UInt32),
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, category_id);


CREATE TABLE IF NOT EXISTS staging.products
(
    product_id          UInt32,
    category_id         UInt32,
    sku                 String,
    name                String,
    unit                String,
    is_active           UInt8,
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, product_id);


CREATE TABLE IF NOT EXISTS staging.suppliers
(
    supplier_id         UInt32,
    name                String,
    inn                 String,
    contact_phone       String,
    is_active           UInt8,
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, supplier_id);


CREATE TABLE IF NOT EXISTS staging.warehouses
(
    warehouse_id        UInt32,
    name                String,
    address             String,
    is_active           UInt8,
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, warehouse_id);


CREATE TABLE IF NOT EXISTS staging.warehouse_zones
(
    zone_id             UInt32,
    warehouse_id        UInt32,
    name                String,
    zone_type           String,
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, zone_id);


CREATE TABLE IF NOT EXISTS staging.receipts
(
    receipt_id          UInt32,
    supplier_id         UInt32,
    warehouse_id        UInt32,
    doc_number          String,
    doc_date            Date,
    status              String,
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, receipt_id);


CREATE TABLE IF NOT EXISTS staging.receipt_items
(
    receipt_item_id     UInt32,
    receipt_id          UInt32,
    product_id          UInt32,
    quantity            Decimal(15,3),
    price               Nullable(Decimal(15,2)),
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, receipt_item_id);


CREATE TABLE IF NOT EXISTS staging.shipments
(
    shipment_id         UInt32,
    warehouse_id        UInt32,
    doc_number          String,
    doc_date            Date,
    status              String,
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, shipment_id);


CREATE TABLE IF NOT EXISTS staging.shipment_items
(
    shipment_item_id    UInt32,
    shipment_id         UInt32,
    product_id          UInt32,
    quantity            Decimal(15,3),
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, shipment_item_id);


CREATE TABLE IF NOT EXISTS staging.stock_movements
(
    movement_id         UInt64,
    product_id          UInt32,
    zone_id             UInt32,
    quantity            Decimal(15,3),
    movement_type       String,
    movement_dt         DateTime,
    document_type       Nullable(String),
    document_id         Nullable(UInt32),
    created_at          DateTime,
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(movement_dt)
ORDER BY (batch_id, movement_id);


CREATE TABLE IF NOT EXISTS staging.stock_balances
(
    product_id          UInt32,
    zone_id             UInt32,
    quantity            Decimal(15,3),
    modified_at         DateTime,
    source_id           String DEFAULT 'postgres_warehouse',
    extracted_at        DateTime,
    batch_id            String,
    source_modified_at  DateTime
)
ENGINE = MergeTree()
ORDER BY (batch_id, product_id, zone_id);


CREATE TABLE IF NOT EXISTS staging.etl_watermarks
(
    source_table        String,
    watermark_value     DateTime,
    batch_id            String,
    updated_at          DateTime
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY source_table;
