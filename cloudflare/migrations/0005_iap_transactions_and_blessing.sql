-- [LAYER: INFRASTRUCTURE]
-- HEAV3NS-SERVER D1 Migration 0005: Mobile In-App Purchases (Apple StoreKit 2 + Google Play v7)
-- Immutable store transaction ledger, first-time bonus tracking, and Blessing Pass expiry.

CREATE TABLE IF NOT EXISTS iap_transactions (
  store_platform TEXT NOT NULL,
  store_tx_id TEXT NOT NULL,
  original_tx_id TEXT,
  account_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  environment TEXT NOT NULL DEFAULT 'Production',
  paid_kching_granted INTEGER NOT NULL DEFAULT 0,
  bonus_kching_granted INTEGER NOT NULL DEFAULT 0,
  blessing_days_granted INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'finalized',
  receipt_hash TEXT NOT NULL,
  created_at TEXT NOT NULL,
  refunded_at TEXT,
  PRIMARY KEY (store_platform, store_tx_id)
);

CREATE INDEX IF NOT EXISTS idx_iap_transactions_account
  ON iap_transactions(account_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_iap_transactions_status
  ON iap_transactions(status, created_at DESC);
