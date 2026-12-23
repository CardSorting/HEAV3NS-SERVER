-- [LAYER: INFRASTRUCTURE]
-- Durable zero-PII live game observability & engagement telemetry in Cloudflare D1 (`heav3ns-ledger`).
-- Tracks exact DAU/WAU/MAU, gameplay sessions, duration, peak CCU, social activity, and IAP KPIs
-- without storing raw usernames, tokens, or chat text.

CREATE TABLE IF NOT EXISTS daily_active_accounts (
  day_utc TEXT NOT NULL,
  account_hash TEXT NOT NULL,
  first_seen_at TEXT NOT NULL,
  last_seen_at TEXT NOT NULL,
  sessions_count INTEGER NOT NULL DEFAULT 1,
  PRIMARY KEY (day_utc, account_hash)
);

CREATE INDEX IF NOT EXISTS idx_daily_active_day ON daily_active_accounts(day_utc DESC);
CREATE INDEX IF NOT EXISTS idx_daily_active_account ON daily_active_accounts(account_hash, day_utc DESC);

CREATE TABLE IF NOT EXISTS game_sessions_log (
  session_id TEXT PRIMARY KEY,
  account_hash TEXT NOT NULL,
  realm_id TEXT NOT NULL DEFAULT 'elrios-main',
  world_slug TEXT NOT NULL,
  hero_id TEXT NOT NULL DEFAULT 'elsword',
  status TEXT NOT NULL DEFAULT 'completed',
  started_at TEXT NOT NULL,
  ended_at TEXT NOT NULL,
  duration_ms INTEGER NOT NULL DEFAULT 0,
  chat_count INTEGER NOT NULL DEFAULT 0,
  zone_transfers INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_game_sessions_started ON game_sessions_log(started_at DESC);
CREATE INDEX IF NOT EXISTS idx_game_sessions_account ON game_sessions_log(account_hash, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_game_sessions_world ON game_sessions_log(world_slug, started_at DESC);

CREATE TABLE IF NOT EXISTS daily_game_metrics (
  day_utc TEXT PRIMARY KEY,
  registrations INTEGER NOT NULL DEFAULT 0,
  logins INTEGER NOT NULL DEFAULT 0,
  auth_failures INTEGER NOT NULL DEFAULT 0,
  peak_ccu INTEGER NOT NULL DEFAULT 0,
  sessions_started INTEGER NOT NULL DEFAULT 0,
  sessions_completed INTEGER NOT NULL DEFAULT 0,
  total_session_ms INTEGER NOT NULL DEFAULT 0,
  town_chats INTEGER NOT NULL DEFAULT 0,
  whispers INTEGER NOT NULL DEFAULT 0,
  cashshop_purchases INTEGER NOT NULL DEFAULT 0,
  gacha_wishes INTEGER NOT NULL DEFAULT 0,
  iap_transactions INTEGER NOT NULL DEFAULT 0,
  iap_revenue_cents INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL
);
