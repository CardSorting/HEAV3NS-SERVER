-- [LAYER: INFRASTRUCTURE]
-- HEAV3NS-SERVER D1 Migration 0001: Core Accounts, Sessions, 16-Slot Roster, Cloud Profiles,
-- Economy Ledger, Companions, Outbox, and Content-Addressed Asset Manifests.

CREATE TABLE IF NOT EXISTS accounts (
  account_id TEXT PRIMARY KEY,
  user_uid INTEGER NOT NULL UNIQUE,
  username TEXT NOT NULL UNIQUE COLLATE NOCASE,
  password_hash TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'active',
  platform_role TEXT NOT NULL DEFAULT 'player',
  session_version INTEGER NOT NULL DEFAULT 1,
  containment_reason TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS auth_sessions (
  session_id TEXT PRIMARY KEY,
  token_hash TEXT NOT NULL UNIQUE,
  account_id TEXT NOT NULL,
  user_uid INTEGER NOT NULL,
  username TEXT NOT NULL,
  platform_role TEXT NOT NULL DEFAULT 'player',
  session_version INTEGER NOT NULL DEFAULT 1,
  revoked INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  FOREIGN KEY (account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_auth_sessions_account ON auth_sessions(account_id);
CREATE INDEX IF NOT EXISTS idx_auth_sessions_exp ON auth_sessions(expires_at);

CREATE TABLE IF NOT EXISTS characters (
  unit_uid INTEGER PRIMARY KEY,
  owner_user_uid INTEGER NOT NULL,
  account_id TEXT NOT NULL,
  client_uid TEXT NOT NULL,
  hero_id TEXT NOT NULL,
  second_class_id TEXT NOT NULL,
  unit_class INTEGER NOT NULL DEFAULT 1,
  nickname TEXT NOT NULL,
  level INTEGER NOT NULL DEFAULT 65,
  exp INTEGER NOT NULL DEFAULT 0,
  ed INTEGER NOT NULL DEFAULT 10000,
  base_hp INTEGER NOT NULL DEFAULT 9800,
  total_hp INTEGER NOT NULL DEFAULT 9800,
  last_map_id INTEGER NOT NULL DEFAULT 20000,
  last_world_slug TEXT NOT NULL DEFAULT 'ruben_village',
  created_at TEXT NOT NULL,
  FOREIGN KEY (account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_characters_account ON characters(account_id);

CREATE TABLE IF NOT EXISTS player_profiles (
  account_id TEXT PRIMARY KEY,
  selected_unit_uid INTEGER,
  selected_client_uid TEXT,
  kching_balance INTEGER NOT NULL DEFAULT 100000,
  inventory_json TEXT NOT NULL DEFAULT '{}',
  cashshop_json TEXT NOT NULL DEFAULT '{}',
  economy_json TEXT NOT NULL DEFAULT '{}',
  companions_json TEXT NOT NULL DEFAULT '{}',
  skills_json TEXT NOT NULL DEFAULT '{}',
  poses_json TEXT NOT NULL DEFAULT '{}',
  worlds_favorites_json TEXT NOT NULL DEFAULT '["ruben_village"]',
  revision INTEGER NOT NULL DEFAULT 1,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS outbox_dispatch (
  event_id TEXT PRIMARY KEY,
  topic TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  dispatched INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  dispatched_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_dispatch(dispatched, created_at);

CREATE TABLE IF NOT EXISTS asset_manifests (
  asset_key TEXT PRIMARY KEY,
  sha256_hex TEXT NOT NULL,
  content_type TEXT NOT NULL,
  byte_length INTEGER NOT NULL,
  bucket_class TEXT NOT NULL DEFAULT 'public_assets',
  updated_at TEXT NOT NULL
);
