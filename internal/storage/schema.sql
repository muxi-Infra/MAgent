-- SDK sessions 与 entries 由 mysqlstore.EnsureSchema 创建。平台时间统一存 UTC。
-- 业务和用户标识区分大小写，避免唯一键冲突时合并不同归属。session_id 与 SDK sessions.id 保持一致。
CREATE TABLE IF NOT EXISTS platform_apps (
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    token_hash VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    allowed_models JSON NOT NULL,
    provider_configs LONGTEXT NOT NULL,
    mcp_configs LONGTEXT NOT NULL,
    allowed_nacos_groups JSON NOT NULL,
    active_config_id BIGINT NULL,
    max_qps INT NOT NULL DEFAULT 50,
    max_concurrent_runs INT NOT NULL DEFAULT 100,
    max_user_concurrent_runs INT NOT NULL DEFAULT 3,
    daily_token_limit BIGINT NOT NULL DEFAULT 10000000,
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_at DATETIME(3) NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    UNIQUE KEY uk_token_hash (token_hash),
    KEY idx_created (created_at DESC, app_id DESC),
    KEY idx_status_created (status, created_at DESC, app_id DESC),
    CHECK (max_qps >= 0 AND daily_token_limit >= 0),
    CHECK (max_user_concurrent_runs BETWEEN 1 AND max_concurrent_runs),
    CHECK (status IN ('active', 'disabled'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_app_configs (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    name VARCHAR(128) NOT NULL,
    config_mode VARCHAR(16) NOT NULL,
    config_yaml LONGTEXT NULL,
    nacos_namespace VARCHAR(128) NULL,
    nacos_group VARCHAR(128) NULL,
    nacos_data_id VARCHAR(128) NULL,
    created_at DATETIME(3) NOT NULL,
    KEY idx_app_created (app_id, created_at DESC, id DESC),
    CHECK (config_mode IN ('inline', 'nacos'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_app_snapshots (
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    config_id BIGINT NOT NULL,
    resolved_yaml LONGTEXT NOT NULL,
    skill_manifest LONGTEXT NOT NULL,
    updated_at DATETIME(3) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_sandbox_accounts (
    account_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    user_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    api_key_enc TEXT NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    UNIQUE KEY uk_app_user (app_id, user_id),
    KEY idx_updated (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_sessions (
    session_id VARCHAR(128) NOT NULL PRIMARY KEY,
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    user_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    agent_id VARCHAR(64) NOT NULL,
    title VARCHAR(255) NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL DEFAULT 'active',
    created_at DATETIME(3) NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    KEY idx_app_user_updated (app_id, user_id, status, updated_at DESC, session_id DESC),
    CHECK (status IN ('active', 'archived'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_runs (
    run_id VARCHAR(128) NOT NULL PRIMARY KEY,
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    user_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    session_id VARCHAR(128) NOT NULL,
    agent_id VARCHAR(64) NOT NULL,
    ephemeral BOOLEAN NOT NULL DEFAULT FALSE,
    instance_id VARCHAR(128) NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL,
    stop_reason VARCHAR(64) NOT NULL DEFAULT '',
    error_message TEXT NULL,
    input_tokens INT NOT NULL DEFAULT 0,
    output_tokens INT NOT NULL DEFAULT 0,
    cache_read_tokens INT NOT NULL DEFAULT 0,
    cache_write_tokens INT NOT NULL DEFAULT 0,
    started_at DATETIME(3) NOT NULL,
    settled_at DATETIME(3) NULL,
    KEY idx_status (status),
    KEY idx_session_started (session_id, started_at DESC),
    CHECK (status IN ('running', 'settled', 'aborted', 'error'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_daily_usage (
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    stat_date DATE NOT NULL,
    tokens_used BIGINT NOT NULL DEFAULT 0,
    updated_at DATETIME(3) NOT NULL,
    PRIMARY KEY (app_id, stat_date),
    CHECK (tokens_used >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_usage_logs (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    run_id VARCHAR(128) NOT NULL,
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    user_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    session_id VARCHAR(128) NOT NULL,
    agent_id VARCHAR(64) NOT NULL,
    usage_type VARCHAR(32) NOT NULL,
    provider VARCHAR(64) NOT NULL,
    model VARCHAR(128) NOT NULL,
    input_tokens INT NOT NULL DEFAULT 0,
    output_tokens INT NOT NULL DEFAULT 0,
    cache_read_tokens INT NOT NULL DEFAULT 0,
    cache_write_tokens INT NOT NULL DEFAULT 0,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL,
    trace_id VARCHAR(128) NOT NULL DEFAULT '',
    created_at DATETIME(3) NOT NULL,
    KEY idx_app_created (app_id, created_at),
    KEY idx_run (run_id),
    KEY idx_session (session_id),
    CHECK (usage_type IN ('inference', 'compaction'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_approval_logs (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    run_id VARCHAR(128) NOT NULL,
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    user_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    session_id VARCHAR(128) NOT NULL,
    tool_call_id VARCHAR(128) NOT NULL,
    tool_name VARCHAR(128) NOT NULL,
    arguments JSON NOT NULL,
    decision VARCHAR(32) NOT NULL,
    reason TEXT NULL,
    created_at DATETIME(3) NOT NULL,
    decided_at DATETIME(3) NOT NULL,
    KEY idx_run_call (run_id, tool_call_id),
    KEY idx_session_created (session_id, created_at),
    CHECK (decision IN ('approved', 'rejected', 'timeout', 'aborted'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
