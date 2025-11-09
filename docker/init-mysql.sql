-- Initialize MySQL for SyncMaster

CREATE TABLE IF NOT EXISTS orders (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_number VARCHAR(50) UNIQUE NOT NULL,
    customer_name VARCHAR(255) NOT NULL,
    total_amount DECIMAL(10, 2),
    status VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert sample data
INSERT INTO orders (order_number, customer_name, total_amount, status) VALUES
    ('ORD-001', 'John Doe', 299.97, 'COMPLETED'),
    ('ORD-002', 'Jane Smith', 149.99, 'PENDING'),
    ('ORD-003', 'Bob Johnson', 199.99, 'SHIPPED');
