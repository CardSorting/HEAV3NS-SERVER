-- [LAYER: INFRASTRUCTURE]
-- Durable server-side chat & whisper audit log archive in Cloudflare D1 (`heav3ns-ledger`).
-- Persisted strictly for backend auditing/moderation; NEVER replayed to players on relog.

CREATE TABLE IF NOT EXISTS chat_logs (
  message_id TEXT PRIMARY KEY,
  channel TEXT NOT NULL,
  realm_id TEXT NOT NULL DEFAULT 'elrios-main',
  world_slug TEXT NOT NULL,
  sender_account_id TEXT,
  sender_uid INTEGER NOT NULL DEFAULT 0,
  sender_nick TEXT NOT NULL,
  recipient_account_id TEXT,
  recipient_nick TEXT,
  message TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_chat_logs_created_at ON chat_logs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_chat_logs_world_created ON chat_logs(world_slug, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_chat_logs_sender_created ON chat_logs(sender_account_id, created_at DESC);
