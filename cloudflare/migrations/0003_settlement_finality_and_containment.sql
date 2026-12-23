-- [LAYER: INFRASTRUCTURE]
-- HEAV3NS-SERVER D1 Migration 0003: Durable Settlement Finality (`durable_tx_outcomes`),
-- Persisted Economic Containment Policy (`economic_containment_policy`), and WAL Checkpoints.
-- Uses strict non-destructive ON CONFLICT DO UPDATE upsert semantics.

CREATE TABLE IF NOT EXISTS durable_tx_outcomes (
  tx_id TEXT PRIMARY KEY,
  account_id TEXT NOT NULL,
  scope TEXT NOT NULL,
  payload_sha256 TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'finalized',
  status_code INTEGER NOT NULL DEFAULT 200,
  response_body_json TEXT NOT NULL,
  wal_seq INTEGER NOT NULL DEFAULT 0,
  receipt_hash TEXT NOT NULL,
  created_at TEXT NOT NULL,
  finalized_at TEXT NOT NULL,
  FOREIGN KEY (account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_tx_outcomes_account ON durable_tx_outcomes(account_id, finalized_at);
CREATE INDEX IF NOT EXISTS idx_tx_outcomes_scope ON durable_tx_outcomes(scope, finalized_at);

CREATE TABLE IF NOT EXISTS economic_containment_policy (
  policy_id TEXT PRIMARY KEY DEFAULT 'global',
  revision INTEGER NOT NULL DEFAULT 1,
  cashshop_enabled INTEGER NOT NULL DEFAULT 1,
  gacha_wish_enabled INTEGER NOT NULL DEFAULT 1,
  registration_enabled INTEGER NOT NULL DEFAULT 1,
  matchmaking_enabled INTEGER NOT NULL DEFAULT 1,
  global_max_cashshop INTEGER NOT NULL DEFAULT 32,
  per_account_max_cashshop INTEGER NOT NULL DEFAULT 4,
  global_max_gacha INTEGER NOT NULL DEFAULT 32,
  per_account_max_gacha INTEGER NOT NULL DEFAULT 4,
  updated_by TEXT NOT NULL DEFAULT 'system',
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS wal_generation_checkpoints (
  generation_id INTEGER PRIMARY KEY,
  active_wal_file TEXT NOT NULL,
  snapshot_seq INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'active',
  updated_at TEXT NOT NULL
);
