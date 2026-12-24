CREATE TABLE IF NOT EXISTS platform_apps (
    app_id VARCHAR(64) NOT NULL PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    token_hash VARCHAR(128) NOT NULL,
    allowed_models JSON NOT NULL,
    allowed_nacos_groups JSON NOT NULL,
    active_config_id BIGINT NULL,
    max_qps INT NOT NULL DEFAULT 50,
    daily_token_limit BIGINT NOT NULL DEFAULT 10000000,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_at DATETIME(3) NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    UNIQUE KEY uk_token_hash (token_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_app_configs (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    app_id VARCHAR(64) NOT NULL,
    name VARCHAR(128) NOT NULL,
    config_mode VARCHAR(16) NOT NULL,
    config_yaml LONGTEXT NULL,
    nacos_namespace VARCHAR(128) NULL,
    nacos_group VARCHAR(128) NULL,
    nacos_data_id VARCHAR(128) NULL,
    created_at DATETIME(3) NOT NULL,
    KEY idx_app_created (app_id, created_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_sessions (
    session_id VARCHAR(128) NOT NULL PRIMARY KEY,
    app_id VARCHAR(64) NOT NULL,
    user_id VARCHAR(128) NOT NULL,
    agent_id VARCHAR(64) NOT NULL,
    title VARCHAR(255) NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_at DATETIME(3) NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    KEY idx_app_user_updated (app_id, user_id, updated_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_usage_logs (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    app_id VARCHAR(64) NOT NULL,
    user_id VARCHAR(128) NOT NULL,
    session_id VARCHAR(128) NOT NULL,
    agent_id VARCHAR(64) NOT NULL,
    model VARCHAR(128) NOT NULL,
    input_tokens INT NOT NULL DEFAULT 0,
    output_tokens INT NOT NULL DEFAULT 0,
    cache_tokens INT NOT NULL DEFAULT 0,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL,
    trace_id VARCHAR(128) NOT NULL DEFAULT '',
    created_at DATETIME(3) NOT NULL,
    KEY idx_app_created (app_id, created_at),
    KEY idx_session (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
