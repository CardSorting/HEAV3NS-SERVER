-- [LAYER: INFRASTRUCTURE]
-- HEAV3NS-SERVER D1 Migration 0008: Promotional Coupon Codes & Redemptions
-- Durable promo code definitions, global redemption caps, and per-account redemption ledger.

CREATE TABLE IF NOT EXISTS promo_codes (
  code TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  kching_amount INTEGER NOT NULL DEFAULT 0,
  astrals_amount INTEGER NOT NULL DEFAULT 0,
  blessing_days INTEGER NOT NULL DEFAULT 0,
  max_redemptions INTEGER,
  redemption_count INTEGER NOT NULL DEFAULT 0,
  active INTEGER NOT NULL DEFAULT 1,
  expires_at_ms INTEGER,
  created_by TEXT NOT NULL DEFAULT 'system',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS promo_redemptions (
  account_id TEXT NOT NULL,
  code TEXT NOT NULL,
  tx_id TEXT NOT NULL,
  kching_granted INTEGER NOT NULL DEFAULT 0,
  astrals_granted INTEGER NOT NULL DEFAULT 0,
  blessing_days_granted INTEGER NOT NULL DEFAULT 0,
  receipt_hash TEXT NOT NULL,
  redeemed_at TEXT NOT NULL,
  PRIMARY KEY (account_id, code)
);

CREATE INDEX IF NOT EXISTS idx_promo_redemptions_account
  ON promo_redemptions(account_id, redeemed_at DESC);

CREATE INDEX IF NOT EXISTS idx_promo_redemptions_code
  ON promo_redemptions(code, redeemed_at DESC);
