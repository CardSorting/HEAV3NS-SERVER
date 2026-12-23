<!-- [LAYER: UI] -->
# Operations & Deployment Playbook (`HEAV3NS-SERVER`)

## Local Development

```bash
# Run Rust server against HEAV3NS-CLIENT staged assets on 127.0.0.1:8080
npm run dev:local

# Run Rust server + local Wrangler Worker on 127.0.0.1:8787
npm run dev:local:worker
```

## Verification Gates

```bash
npm run verify:quick     # ~2s: joy-check, security-policy, workspace-doctor, docs-check, Worker DO tests
npm run verify           # Full parallel gate including Rust fmt, unit/acceptance tests, and clippy -D warnings
```

## Cloudflare Production Provisioning

Before running `npm run deploy`:

1. Create fresh Cloudflare resources (D1 `heav3ns-ledger`, distinct R2 buckets `heav3ns-r2-private` and `heav3ns-r2-public`, KV `TOKEN_CACHE`, Queues `heav3ns-dispatch-queue` & `heav3ns-dispatch-dlq`).
2. Update the placeholder IDs in `cloudflare/wrangler.toml`.
3. Configure production secrets via `wrangler secret put`: `HEAV3NS_MASTER_SECRET`, `HEAV3NS_INTERNAL_SECRET`, and `HEAV3NS_ADMIN_KEY`.
4. Ensure Docker Desktop is running (`docker info`) and execute `npm run deploy`.
