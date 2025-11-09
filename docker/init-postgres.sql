-- Initialize PostgreSQL for SyncMaster

CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    age INTEGER,
    active BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS products (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    price DECIMAL(10, 2),
    quantity INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert sample data
INSERT INTO users (name, email, age, active) VALUES
    ('John Doe', 'john@example.com', 30, true),
    ('Jane Smith', 'jane@example.com', 25, true),
    ('Bob Johnson', 'bob@example.com', 35, false);

INSERT INTO products (name, description, price, quantity) VALUES
    ('Product A', 'Description A', 99.99, 100),
    ('Product B', 'Description B', 149.99, 50),
    ('Product C', 'Description C', 199.99, 75);
