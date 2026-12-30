# Tasks

## Phase 0 — OpenSpec scaffolding (this PR)

- [x] Create `openspec/` directory in `koios-artifacts`
- [x] Write `proposal.md`, `tasks.md`, `design.md`
- [x] Write capability `spec.md` files under `openspec/specs/`:
  - `pool-offchain-metadata-cache/spec.md`
  - `pool-offchain-fetcher/spec.md`
  - `pool-meta-fetcher-config/spec.md`
  - `pool-rpc-repointing/spec.md`
- [ ] Validate via `openspec validate add-pool-offchain-fetcher --strict` (tool not installed yet)
- [x] Brainstorm config painpoints and lock schema (user review checkpoint)

## Phase 1 — SQL migrations (`files/grest/rpc/`)

- [x] Create `00_cached_tables/pool_offchain_metadata.sql` and `pool_offchain_fetch_error.sql`
  - DDL for `grest.pool_offchain_metadata` including retry/outcome columns
  - DDL and indexes for the failure audit log
  - GRANTs to `web_anon` (SELECT) and `grest_owner` (write)
- [x] Add `grest_owner` role in `db-scripts/basics.sql`
- [x] Modify `pool/pool_info.sql` — LEFT JOIN new table for `meta_json`; **no new columns**
- [x] Modify `pool/pool_list.sql` — `ticker` from `meta_json->>'ticker'`
- [x] Modify `pool/pool_metadata.sql` — LEFT JOIN new table for `meta_json`
- [x] Note: `pool/pool_updates.sql` is intentionally NOT modified (historical data source)
- [x] Deployment requires no migration or fallback; deploy SQL + run daemon (still missing)

## Phase 2 — Go daemon skeleton (`files/grest/pool-meta-fetcher/`)

- [x] `go mod init github.com/cardano-community/koios-artifacts/pool-meta-fetcher`
- [x] `cmd/pool-meta-fetcher/main.go` — flag parsing, signal handling, lifecycle
- [x] `internal/config/config.go` — YAML loader, defaults, cross-field validation
- [x] `internal/storage/postgres.go` — pgxpool, prepared statements, upsert, work-queue query
- [x] `internal/health/health.go` — `/healthz`, `/readyz` server

## Phase 3 — Fetcher implementation

- [x] `internal/ipfilter/ipfilter.go` — DNS-resolve + deny list + custom `DialContext`
- [x] `internal/fetcher/pool.go` — per-pool work item, in-memory retry counter, backoff
- [x] `internal/fetcher/fetcher.go` — cycle loop, worker pool, batched result aggregation
- [x] Hash validation using `golang.org/x/crypto/blake2b` (Size=256)
- [x] Configurable response validators: size, content-type, JSON required fields, depth,
  string length, hash check (toggle)
- [x] Per-pool override support (`pools_overrides` list in config)

## Phase 4 — Observability & ops

- [x] Structured logging (`log/slog`, JSON or text, configurable)
- [x] Dockerfile (multi-stage, distroless base)
- [x] systemd unit (`systemd/koios-pool-meta-fetcher.service`)
- [x] README.md with install/run/debug/log interpretation
- [x] Makefile targets: `build`, `test`, `lint`, `docker`, `run`, `migrate`

## Phase 5 — Tests

- [x] Unit tests for config validation (every default, every override, every invalid input)
- [ ] Unit tests for IP filter (RFC1918 + IPv6 ULAs + DNS-rebind scenario)
- [x] Unit tests for hash validator (positive + negative vectors from cardano-db-sync tests)
- [x] Unit tests for JSON validators (missing fields, oversized strings, depth limit)
- [ ] Integration test: docker-compose with PostgreSQL, run daemon against fixture pool data
- [ ] Golden-file tests for response shapes (`specs/createspecs.py --check` must pass)
- [ ] Regression: existing schemathesis suite in `tests/` must pass against repointed RPCs

## Phase 6 — Docs & CI

- [x] Update `AGENT.md` `00_cached_tables` section to reference new table
- [x] Add `## Pool metadata fetching` section to `README.md` and a sub-doc
- [x] Note: operators must set `insert_options.offchain_pool_data: disable` in db-sync config
- [x] Add Go build lane to `.github/workflows/`

## Phase 7 — Validation gates (must all pass before merge)

- [ ] `openspec validate add-pool-offchain-fetcher --strict` passes
- [ ] All unit + integration tests green
- [x] `go test -race ./...` passes
- [ ] `golangci-lint run` passes
- [ ] `python3 specs/createspecs.py --check` passes (response shapes unchanged)
- [ ] `pytest -q tests/test_pool_account_endpoints.py` passes against a live instance
- [ ] Manual: spin up docker-compose stack, observe daemon populate `grest.pool_offchain_metadata`
  for a fixture pool set within one poll cycle
