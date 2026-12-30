-- SDK sessions 与 entries 由 mysqlstore.EnsureSchema 创建。平台时间统一存 UTC。
-- 业务和用户标识区分大小写，避免唯一键冲突时合并不同归属。session_id 与 SDK sessions.id 保持一致。
CREATE TABLE IF NOT EXISTS platform_sandbox_apps (
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    sandbox_app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    app_key_enc TEXT NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    UNIQUE KEY uk_sandbox_app_id (sandbox_app_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS platform_sandbox_accounts (
    account_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    user_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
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
