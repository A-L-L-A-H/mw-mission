---
contract: "DOCUMENTATION_CONTRACT.md"
id: "AGENTS"
version: "1.0.0"
owner: "mission-team"
status: "implemented"
last_verified: "2026-12-07"
---
# AGENTS.md

mw-mission — Mission Control.

## Exec

| Key | Value |
|---|---|
| Mode | Autonomous. Zero micro-confirmations on safe tasks. |
| Repo | `A-L-L-A-H/mw-mission` · branch `main` |
| Stack | Rust |
| Profile | ops |
| Loop | `DISCOVER → PLAN → AUDIT → IMPLEMENT → VERIFY → DOCUMENT → PUSH → EVOLVE` |

## Language Standards

- **rustfmt**: `cargo fmt`
- **clippy**: `cargo clippy -- -D warnings`
- **cargo-check**: `cargo check`
- **cargo-test**: `cargo test`

## API Endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/health` | GET | Health check |

## Security

- Default-deny: every route needs a verified principal
- Only explicit public allowlist (`/health`, `/ready`, onboarding, non-prod `/docs`) is anonymous
- `company_id` on every row, derived from the principal and fail-closed
- Parameterized values only, plus a column/sort identifier allowlist
- No raw string queries; no arbitrary-SQL tool on the public surface

## Commands

- `cargo run` — start the service
- `cargo test` — run all tests
- `cargo build` — build the binary

## Documentation

- See `README.md` for service overview
- API docs at `/health` endpoint
- See `docs/` for deployment and operations guides

## Forbidden

- Do not reimplement the workspace registry, standards policy, ownership rules, or drift engine
- The canonical implementation belongs to `mw-workspace`
