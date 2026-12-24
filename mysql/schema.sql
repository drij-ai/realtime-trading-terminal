CREATE DATABASE IF NOT EXISTS smartapi_feed;
USE smartapi_feed;

CREATE TABLE IF NOT EXISTS tracked_symbols (
    id INT AUTO_INCREMENT PRIMARY KEY,
    symbol VARCHAR(50) NOT NULL,
    token VARCHAR(30) NOT NULL UNIQUE,
    exchange_type INT NOT NULL DEFAULT 1,
    is_active TINYINT(1) NOT NULL DEFAULT 1,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS live_ticks (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    token VARCHAR(30) NOT NULL,
    exchange_type INT NOT NULL,
    subscription_mode INT NOT NULL,
    ltp DECIMAL(12, 2) NOT NULL,
    sequence_number BIGINT NULL,
    exchange_timestamp BIGINT NULL,
    received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_token_time (token, received_at)
);

CREATE TABLE IF NOT EXISTS latest_quotes (
    token VARCHAR(30) PRIMARY KEY,
    exchange_type INT NOT NULL,
    ltp DECIMAL(12, 2) NOT NULL,
    exchange_timestamp BIGINT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
