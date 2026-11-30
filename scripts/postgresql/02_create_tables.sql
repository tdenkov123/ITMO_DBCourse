BEGIN;

CREATE TABLE IF NOT EXISTS categories (
    category_id     SERIAL PRIMARY KEY,
    name            VARCHAR(200) NOT NULL,
    parent_id       INTEGER REFERENCES categories(category_id),
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS products (
    product_id      SERIAL PRIMARY KEY,
    category_id     INTEGER NOT NULL REFERENCES categories(category_id),
    sku             VARCHAR(50) NOT NULL UNIQUE,
    name            VARCHAR(300) NOT NULL,
    unit            VARCHAR(20) NOT NULL,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS suppliers (
    supplier_id     SERIAL PRIMARY KEY,
    name            VARCHAR(300) NOT NULL,
    inn             VARCHAR(20),
    contact_phone   VARCHAR(50),
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS warehouses (
    warehouse_id    SERIAL PRIMARY KEY,
    name            VARCHAR(200) NOT NULL,
    address         VARCHAR(500),
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS warehouse_zones (
    zone_id         SERIAL PRIMARY KEY,
    warehouse_id    INTEGER NOT NULL REFERENCES warehouses(warehouse_id),
    name            VARCHAR(100) NOT NULL,
    zone_type       VARCHAR(30) NOT NULL,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS receipts (
    receipt_id      SERIAL PRIMARY KEY,
    supplier_id     INTEGER NOT NULL REFERENCES suppliers(supplier_id),
    warehouse_id    INTEGER NOT NULL REFERENCES warehouses(warehouse_id),
    doc_number      VARCHAR(50) NOT NULL,
    doc_date        DATE NOT NULL,
    status          VARCHAR(20) NOT NULL,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS receipt_items (
    receipt_item_id SERIAL PRIMARY KEY,
    receipt_id      INTEGER NOT NULL REFERENCES receipts(receipt_id),
    product_id      INTEGER NOT NULL REFERENCES products(product_id),
    quantity        NUMERIC(15,3) NOT NULL CHECK (quantity > 0),
    price           NUMERIC(15,2),
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS shipments (
    shipment_id     SERIAL PRIMARY KEY,
    warehouse_id    INTEGER NOT NULL REFERENCES warehouses(warehouse_id),
    doc_number      VARCHAR(50) NOT NULL,
    doc_date        DATE NOT NULL,
    status          VARCHAR(20) NOT NULL,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS shipment_items (
    shipment_item_id SERIAL PRIMARY KEY,
    shipment_id     INTEGER NOT NULL REFERENCES shipments(shipment_id),
    product_id      INTEGER NOT NULL REFERENCES products(product_id),
    quantity        NUMERIC(15,3) NOT NULL CHECK (quantity > 0),
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS stock_movements (
    movement_id     SERIAL PRIMARY KEY,
    product_id      INTEGER NOT NULL REFERENCES products(product_id),
    zone_id         INTEGER NOT NULL REFERENCES warehouse_zones(zone_id),
    quantity        NUMERIC(15,3) NOT NULL,
    movement_type   VARCHAR(30) NOT NULL,
    movement_dt     TIMESTAMP NOT NULL,
    document_type   VARCHAR(20),
    document_id     INTEGER,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS stock_balances (
    product_id      INTEGER NOT NULL REFERENCES products(product_id),
    zone_id         INTEGER NOT NULL REFERENCES warehouse_zones(zone_id),
    quantity        NUMERIC(15,3) NOT NULL DEFAULT 0,
    modified_at     TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, zone_id)
);


CREATE INDEX IF NOT EXISTS idx_products_category       ON products(category_id);
CREATE INDEX IF NOT EXISTS idx_products_modified       ON products(modified_at);

CREATE INDEX IF NOT EXISTS idx_receipts_supplier_id    ON receipts(supplier_id);
CREATE INDEX IF NOT EXISTS idx_receipts_warehouse_id   ON receipts(warehouse_id);
CREATE INDEX IF NOT EXISTS idx_receipts_doc_date       ON receipts(doc_date);
CREATE INDEX IF NOT EXISTS idx_receipts_modified       ON receipts(modified_at);

CREATE INDEX IF NOT EXISTS idx_receipt_items_receipt   ON receipt_items(receipt_id);
CREATE INDEX IF NOT EXISTS idx_receipt_items_product   ON receipt_items(product_id);

CREATE INDEX IF NOT EXISTS idx_shipments_warehouse     ON shipments(warehouse_id);
CREATE INDEX IF NOT EXISTS idx_shipments_doc_date      ON shipments(doc_date);
CREATE INDEX IF NOT EXISTS idx_shipments_modified      ON shipments(modified_at);

CREATE INDEX IF NOT EXISTS idx_shipment_items_shipment ON shipment_items(shipment_id);
CREATE INDEX IF NOT EXISTS idx_shipment_items_product  ON shipment_items(product_id);

CREATE INDEX IF NOT EXISTS idx_movements_product       ON stock_movements(product_id);
CREATE INDEX IF NOT EXISTS idx_movements_zone          ON stock_movements(zone_id);
CREATE INDEX IF NOT EXISTS idx_movements_dt            ON stock_movements(movement_dt);
CREATE INDEX IF NOT EXISTS idx_movements_type          ON stock_movements(movement_type);
CREATE INDEX IF NOT EXISTS idx_movements_document      ON stock_movements(document_type, document_id);
CREATE INDEX IF NOT EXISTS idx_movements_modified      ON stock_movements(modified_at);

CREATE INDEX IF NOT EXISTS idx_balances_zone           ON stock_balances(zone_id);

COMMIT;
