# Tasks

## Phase 0 — OpenSpec scaffolding

- [x] Create `openspec/` directory in `koios-artifacts`
- [x] Write `proposal.md`, `tasks.md`, `design.md`
- [x] Write capability `spec.md` files under `openspec/specs/`:
  - `pool-offchain-metadata-cache/spec.md`
  - `pool-offchain-fetcher/spec.md`
  - `pool-meta-fetcher-config/spec.md`
  - `pool-rpc-repointing/spec.md`
- [ ] Validate via `openspec validate add-pool-offchain-fetcher --strict` (CLI not installed in this environment)
- [x] Brainstorm config painpoints and lock schema (user review checkpoint)

## Phase 1 — SQL migrations (`files/grest/rpc/`)

- [x] Create `00_cached_tables/pool_offchain_metadata.sql` and `pool_offchain_fetch_error.sql`
  - DDL for `grest.pool_offchain_metadata` including retry/outcome columns
  - DDL and indexes for the failure audit log
  - GRANTs to `web_anon` (SELECT) and `grest_owner` (IUD/sequence usage)
- [x] Add `grest_owner` role in `db-scripts/basics.sql` (also created idempotently by migration)
- [x] Modify `pool/pool_info.sql` — LEFT JOIN new table for `meta_json`; **no new columns**
- [x] Modify `pool/pool_list.sql` — `ticker` from `meta_json->>'ticker'`
- [x] Modify `pool/pool_metadata.sql` — LEFT JOIN new table for `meta_json`
- [x] Modify `pool/pool_updates.sql` — LEFT JOIN new table on `pool_id` + `last_pool_update_id` (historical updates return NULL metadata)
- [x] Add `files/grest/cron/jobs/pool-offchain-fetch-error-prune.sh` (default 30-day retention)
- [x] Deployment requires no data migration or fallback; deploy SQL + run daemon (daemon applies embedded migrations)
- [x] Keep embedded migrations in sync with SQL mirror (`schema_sync_test.go`)

## Phase 2 — Go daemon skeleton (`files/grest/pool-meta-fetcher/`)

- [x] `go mod init github.com/cardano-community/koios-artifacts/pool-meta-fetcher`
- [x] `cmd/pool-meta-fetcher/main.go` — flag parsing (`--config`, `--migrate-only`), signal handling, lifecycle
- [x] `internal/config/config.go` — YAML loader, defaults including `schema_name`, strict validation, `dijkstra` network
- [x] `internal/storage/postgres.go` — pgxpool, migrations, upsert via staging table, work-queue discovery, failure persistence
- [x] `internal/health/health.go` — `/healthz`, `/readyz`, gated `/debug/pools` server

## Phase 3 — Fetcher implementation

- [x] `internal/ipfilter/ipfilter.go` — DNS-resolve + deny list + custom `DialContext` + per-pool policy override
- [x] `internal/fetcher/pool.go` — per-pool work item, in-memory debug retry counter, options
- [x] `internal/fetcher/fetcher.go` — cycle loop, paged discovery, worker pool, allow/deny/override filtering, batched result aggregation
- [x] Hash validation using `golang.org/x/crypto/blake2b` (Size=256; `none` disables)
- [x] Configurable response validators: size, content-type, redirects, JSON required fields, depth,
  string length, max keys/array length, optional additional fields, hash logging toggle
- [x] Per-pool override support (`pools_overrides` list in config)
- [x] DB-persisted retry/backoff (`consecutive_failures`, `next_attempt_at`)

## Phase 4 — Observability & ops

- [x] Structured logging (`log/slog`, JSON or text, configurable)
- [x] Dockerfile (multi-stage, distroless nonroot base)
- [x] systemd unit (`systemd/koios-pool-meta-fetcher.service`)
- [x] README.md with install/run/debug/log interpretation
- [x] Makefile targets: `build`, `test`, `test-race`, `lint`, `fmt`, `vet`, `docker`, `run`, `migrate`, `install`, `uninstall`
- [x] CI unit + PostgreSQL integration test workflow and binary build workflow

## Phase 5 — Tests

- [x] Unit tests for config validation (defaults, overrides, invalid inputs, schema_name, socket URLs)
- [x] Unit tests for IP filter (RFC1918 + IPv6 ULAs + allow list + policy override)
- [x] Unit tests for hash validator (positive + negative vectors / mismatch / none)
- [x] Unit tests for JSON validators (missing fields, oversized strings, depth limit, additional fields)
- [x] Integration tests: Postgres + `httptest` (`internal/fetcher/integration_test.go`, `internal/storage/postgres_integration_test.go`, enabled with `KOIOS_PG_TEST_DSN`)
- [x] Schema mirror test (`schema_sync_test.go` compares RPC SQL with embedded migrations)
- [x] `python3 specs/createspecs.py --check` passes
- [ ] Regression: existing pytest/Schemathesis suite in `tests/` must pass against a live instance

## Phase 6 — Docs & CI

- [x] Update `AGENT.md` with new tables, daemon, cron jobs, API tests and function lists
- [x] Update root `README.md` repository map and add pool metadata fetcher/testing sections
- [x] Keep `files/grest/pool-meta-fetcher/README.md` with configuration/deployment notes
- [x] Note: operators must set `insert_options.offchain_pool_data: disable` in db-sync config
- [x] Add Go build/test lane to `.github/workflows/` and binary archive workflow

## Phase 7 — Validation gates

- [ ] `openspec validate add-pool-offchain-fetcher --strict` passes (CLI not installed)
- [x] Unit tests green (`go test ./...` and `go test -race -count=1 ./...` in `files/grest/pool-meta-fetcher`)
- [ ] `golangci-lint run` passes (not installed in this environment)
- [x] `python3 specs/createspecs.py --check` passes
- [ ] `pytest -q tests/test_pool_account_endpoints.py` passes against a live instance
- [ ] Manual: spin up docker-compose stack, observe daemon populate `grest.pool_offchain_metadata`
  for a fixture pool set within one poll cycle
