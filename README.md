<!-- [LAYER: UI] -->
# HEAV3NS Game Server

This is the online server that powers **HEAV3NS** (`https://play.onjoysword.top`).

It handles accounts, logins, saving your characters and items, chat, guilds, shops, purchases, and letting players see each other in towns.

## What's in each folder?

- **`src/`** — The main game server code (logins, saves, towns, chat, shop, and game rules).
- **`cloudflare/`** — The front door on Cloudflare that routes requests, keeps player saves backed up, and runs the server online.
- **`bin/`** — Helper scripts to test, start locally, and publish updates.
- **`tests/`** — Automated tests to make sure everything works before publishing.
- **`docs/`** — Extra guides and technical notes ([architecture](docs/ARCHITECTURE.md), [API list](docs/API_CONTRACT.md), [operations](docs/OPERATIONS.md)).

## Run it on your computer

Run the game server locally on `http://127.0.0.1:8080`:

```bash
npm run dev:local
```

Or run both the server and the local Cloudflare front door on `http://127.0.0.1:8787`:

```bash
npm run dev:local:worker
```

## Test everything

```bash
npm run verify
```

## Publish a new version

Check that everything is ready, then publish to Cloudflare:

```bash
node bin/deploy-preflight.mjs
node bin/deploy.mjs all
```
