-- REC / ZONE ONLINE
-- Database schema for PostgreSQL
-- The current server.js also creates/updates the accounts table automatically.

CREATE TABLE IF NOT EXISTS accounts (
    id BIGSERIAL PRIMARY KEY,
    username VARCHAR(32) UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    balance BIGINT NOT NULL DEFAULT 0,
    banned_until TIMESTAMPTZ,
    ban_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_login TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_accounts_username
    ON accounts(username);

CREATE INDEX IF NOT EXISTS idx_accounts_banned_until
    ON accounts(banned_until);

CREATE TABLE IF NOT EXISTS player_profiles (
    account_id BIGINT PRIMARY KEY
        REFERENCES accounts(id) ON DELETE CASCADE,
    level INTEGER NOT NULL DEFAULT 1,
    experience BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
