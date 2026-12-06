CREATE TABLE IF NOT EXISTS orders (
    order_id VARCHAR(36) PRIMARY KEY,
    customer_id VARCHAR(36) NOT NULL,
    product_category VARCHAR(50) NOT NULL,
    order_value NUMERIC(10, 2) NOT NULL,
    order_status VARCHAR(30) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS shipments (
    shipment_id VARCHAR(36) PRIMARY KEY,
    order_id VARCHAR(36) NOT NULL REFERENCES orders(order_id),
    warehouse_id VARCHAR(20) NOT NULL,
    carrier VARCHAR(40) NOT NULL,
    promised_delivery_ts TIMESTAMP NOT NULL,
    actual_delivery_ts TIMESTAMP,
    delivery_status VARCHAR(30) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Captures full "before" and "after" row images in the WAL on UPDATE/DELETE
ALTER TABLE orders REPLICA IDENTITY FULL;
ALTER TABLE shipments REPLICA IDENTITY FULL;