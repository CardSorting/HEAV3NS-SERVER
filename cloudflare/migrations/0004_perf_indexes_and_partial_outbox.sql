-- [LAYER: INFRASTRUCTURE]
-- HEAV3NS-SERVER D1 Migration 0004: Performance Indexes & Partial Outbox/GC Indexes
-- (mirrors GALXAI D1 Wave 1-3 migrations 0012..0014 eliminating full-table scans on cron/auth).

DROP INDEX IF EXISTS idx_outbox_pending;
CREATE INDEX IF NOT EXISTS idx_outbox_pending_only
  ON outbox_dispatch(created_at)
  WHERE dispatched = 0;

CREATE INDEX IF NOT EXISTS idx_outbox_dispatched_cleanup
  ON outbox_dispatch(dispatched_at)
  WHERE dispatched = 1;

CREATE INDEX IF NOT EXISTS idx_r2_gc_pending_only
  ON r2_gc_outbox(created_at)
  WHERE deleted = 0;

CREATE INDEX IF NOT EXISTS idx_accounts_status_updated
  ON accounts(status, updated_at);
