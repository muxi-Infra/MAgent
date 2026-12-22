CREATE TABLE IF NOT EXISTS sessions (
    id VARCHAR(128) NOT NULL PRIMARY KEY,
    version INT NOT NULL,
    cwd TEXT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    parent_session VARCHAR(128) NOT NULL DEFAULT '',
    profile VARCHAR(128) NOT NULL DEFAULT '',
    leaf_id VARCHAR(128) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS entries (
    seq BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    session_id VARCHAR(128) NOT NULL,
    id VARCHAR(128) NOT NULL,
    parent_id VARCHAR(128) NOT NULL DEFAULT '',
    type VARCHAR(64) NOT NULL,
    payload LONGTEXT NOT NULL,
    timestamp DATETIME(6) NOT NULL,
    UNIQUE KEY uk_session_entry (session_id, id),
    KEY idx_session_seq (session_id, seq),
    KEY idx_session_parent (session_id, parent_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
