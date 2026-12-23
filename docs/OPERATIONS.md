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

## Cloudflare Production Provisioning (Live)

`HEAV3NS-SERVER` runs on dedicated, `galxai-*`-isolated Cloudflare resources:

- **Worker & Containers**: `heav3ns-edge-fabric` (`https://api.heav3ns.com`, custom domain on zone `heav3ns.com`; serves client origin `https://play.onjoysword.top`)
- **D1 Database**: `heav3ns-ledger` (`b3ca070c-f822-4554-945e-824d604665a8`, migrations `0001`–`0005` applied remotely)
- **R2 Buckets**: `heav3ns-r2-private` (`ARTIFACTS`) and `heav3ns-r2-public` (`PUBLIC_ASSETS`, serving `/v1/assets/*` with `GET`/`HEAD`, RFC 7233 `206 Partial Content` Range streaming, CORS, and `1y immutable` CDN headers)
- **KV Namespace**: `heav3ns-token-cache` (`5833df8d44b348e3aab7a37d018fc201`)
- **Queues**: `heav3ns-dispatch-queue` + `heav3ns-dispatch-dlq`
- **Production Secrets** (managed via `wrangler secret bulk` / `secret put`): `HEAV3NS_MASTER_SECRET`, `HEAV3NS_INTERNAL_SECRET`, `HEAV3NS_ADMIN_KEY`

Deploy non-interactively (ensure Docker Desktop is running via `docker info`):

```bash
npm run preflight
npm run deploy        # applies remote D1 migrations + builds & deploys Worker + Container
npm run deploy:worker # builds & deploys Worker + Container only
```
