<!-- [LAYER: UI] -->
# Security Policy (`HEAV3NS-SERVER`)

- **Password & Token Hygiene:** Passwords are hashed exclusively with OWASP Argon2id (`m=19456 KiB, t=2, p=1`). Session bearer tokens are persisted as `sha256:` digests; raw tokens are never logged or stored.
- **Bucket Isolation:** Private operational artifacts (`ARTIFACTS`) and public game CDN assets (`PUBLIC_ASSETS`) are strictly separated and enforced by [`bin/security-policy-check.mjs`](bin/security-policy-check.mjs).
- **Fail-Closed Boundaries:** Platform Admin routes (`/v1/admin/*`) and internal Durable Object routes (`/internal/*`) fail closed with constant-time secret verification.
- **Safe SQL Upserts:** D1 migrations and queries prohibit destructive `INSERT OR REPLACE` / `REPLACE INTO` on foreign-key tables; all upserts use `ON CONFLICT DO UPDATE`.
- **Poison-Free Concurrency:** All shared runtime state uses `SharedState<T>` (`parking_lot::RwLock`) and `StripedLocks<N>` with bounded sliding-window rate limiters.
