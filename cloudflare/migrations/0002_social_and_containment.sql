-- [LAYER: INFRASTRUCTURE]
-- HEAV3NS-SERVER D1 Migration 0002: Guilds, Sparring & Roleplay Rooms, Matchmaking Tickets,
-- Security Telemetry Audits, and R2 Garbage Collection Outbox.

CREATE TABLE IF NOT EXISTS guilds (
  guild_id TEXT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE COLLATE NOCASE,
  emblem TEXT NOT NULL DEFAULT '👑',
  tagline TEXT NOT NULL DEFAULT '',
  notice TEXT NOT NULL DEFAULT '',
  level INTEGER NOT NULL DEFAULT 1,
  honor_exp INTEGER NOT NULL DEFAULT 0,
  max_members INTEGER NOT NULL DEFAULT 50,
  skills_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS guild_members (
  guild_id TEXT NOT NULL,
  account_id TEXT NOT NULL,
  user_uid INTEGER NOT NULL,
  nickname TEXT NOT NULL,
  hero_id TEXT NOT NULL,
  second_class_id TEXT NOT NULL,
  grade TEXT NOT NULL DEFAULT 'GUG_NORMAL_USER',
  honor_contributed INTEGER NOT NULL DEFAULT 0,
  joined_at TEXT NOT NULL,
  PRIMARY KEY (guild_id, account_id),
  FOREIGN KEY (guild_id) REFERENCES guilds(guild_id) ON DELETE CASCADE,
  FOREIGN KEY (account_id) REFERENCES accounts(account_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS sparring_rooms (
  room_id TEXT PRIMARY KEY,
  room_code TEXT NOT NULL UNIQUE,
  channel_id TEXT NOT NULL DEFAULT 'PCC_FREE',
  mode TEXT NOT NULL DEFAULT 'free_training',
  theme TEXT NOT NULL DEFAULT 'fantasy',
  mood TEXT NOT NULL DEFAULT 'cozy',
  title TEXT NOT NULL,
  scenario TEXT NOT NULL DEFAULT '',
  stage_slug TEXT NOT NULL DEFAULT 'ruben_training',
  host_account_id TEXT NOT NULL,
  host_nickname TEXT NOT NULL,
  max_players INTEGER NOT NULL DEFAULT 8,
  slots_json TEXT NOT NULL DEFAULT '[]',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sparring_chronicles (
  entry_id TEXT PRIMARY KEY,
  room_id TEXT NOT NULL,
  sender TEXT NOT NULL,
  kind TEXT NOT NULL DEFAULT 'dialogue',
  body TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY (room_id) REFERENCES sparring_rooms(room_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_chronicles_room ON sparring_chronicles(room_id, created_at);

CREATE TABLE IF NOT EXISTS security_audit_events (
  event_id TEXT PRIMARY KEY,
  category TEXT NOT NULL,
  severity TEXT NOT NULL,
  actor TEXT NOT NULL,
  detail TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_created ON security_audit_events(created_at);

CREATE TABLE IF NOT EXISTS r2_gc_outbox (
  gc_id TEXT PRIMARY KEY,
  bucket_class TEXT NOT NULL DEFAULT 'private_artifacts',
  object_key TEXT NOT NULL,
  deleted INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
