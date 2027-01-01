# Design

## 1. Single table, current state only

One row per pool, upserted in place. Matches the user's "save only current" requirement.
Mirrors db-sync's `public.off_chain_pool_data` semantics (one row per `(pool_id, pmr_id)`
tuple, with `pmr_id` provenance tracked via `last_pool_update_id`).

Why upsert-in-place rather than versioned:
- API consumers (everything in `grest.pool_*`) want the *current* view, not history.
- Disk cost is constant (~3000 pools × ~8 KiB avg = ~24 MiB).
- Auditing is delegated to `last_polled` + on-chain joinability through `last_pool_update_id`,
  plus the append-only `grest.pool_offchain_fetch_error` log for failures.
- Retry state (`consecutive_failures`, `next_attempt_at`, `last_succeeded_polled_at`,
  `last_failed_polled_at`) lives on the same row so it survives daemon restarts.

## 2. No hash enforcement at write time — and no live-verification column in the RPCs

The user's stated goal is to capture the *current* raw off-chain payload. Enforcing hash-match
at write time would discard SPOs who briefly misconfigure their infrastructure (deploy a buggy
metadata file, then fix it within the poll cycle).

By storing unconditionally, the API consumers see what the SPO is *actually* serving.

**We do NOT expose a live-verification column** (e.g. `meta_hash_match` on `grest.pool_info`).
That would conflate the data-fetch story with a verification story and grow the API surface.
Operators wanting to know whether the current fetched hash matches the on-chain declared hash
can JOIN themselves:

```sql
SELECT (pom.meta_hash = pmr.hash) AS hash_matches
FROM grest.pool_offchain_metadata pom
JOIN public.pool_update pu ON pu.id = pom.last_pool_update_id
JOIN public.pool_metadata_ref pmr ON pmr.id = pu.meta_id
WHERE pom.pool_id = $1;
```

We still **log** hash mismatches (info-level, deduplicated per cycle) so operators can monitor
drift; `fetch.validation.hash.log_mismatches` toggles that logging.

## 3. `is_valid` semantics

For a successful fetch, the row is upserted in place with `is_valid = TRUE` and populated
`meta_hash` / `meta_json`.

`is_valid = FALSE` is only set when the daemon has to create a placeholder row from a
*first failed attempt* (`meta_hash`/`meta_json` NULL, URL retained) so the discovery query can
retry it on the failure cadence. In the typical refresh-failure case, a failed fetch does NOT
touch the existing row's payload fields — the last known-good stays in place. The `is_valid`
column on `grest.pool_offchain_metadata` reflects the validity of *this row's contents*, not
the network health of the pool.

The `is_valid` flag is **orthogonal to hash agreement**. A row can have `is_valid = TRUE`
with a mismatched `meta_hash` — we still stored the payload, the JSON parses, etc. Hash
mismatches are info-logged but don't flip `is_valid`.

## 4. Body size cap raised from SMASH's 512 B by default

SMASH hardcodes 512 bytes (`OffChain/Http.hs:82`). Real-world pool JSON is typically 1–8 KiB
but can be larger (long descriptions, multiple social URLs).

Default: **524288 bytes (512 KiB)**. Configurable up and down (`fetch.validation.max_body_bytes`),
with a **5 MiB hard ceiling** (`5242880`) and `min_body_bytes < max_body_bytes`. Per-pool
overrides can raise the cap up to the same 5 MiB ceiling.

The cap is enforced at fetch time before parsing; the live table stores parsed `meta_json` and
the 32-byte `meta_hash`, not raw body bytes. There is no DB body-size CHECK; only `meta_hash`
NULL-or-32-bytes is enforced by the schema.

## 5. Hash algorithm: Blake2b-256 (NOT SHA-256)

Cardano's `PoolMetadataHash` is Blake2b keyed-variant, 32 bytes (`cardano-crypto` +
`OffChain/Http.hs:60`). The Go implementation uses `golang.org/x/crypto/blake2b` with
`Size = 256`. `fetch.validation.hash.algorithm: "none"` skips computation and stores NULL in
`meta_hash` (it does not write 32 zero bytes).

## 6. Private IP blocking at connect time (DNS-rebind safe)

SMASH blocks RFC1918 / loopback / link-local ranges by resolving the URL host first and
checking the resolved IP before `connect`. We mirror this using a custom
`http.Transport.DialContext` that:
1. Resolves the host via `net.DefaultResolver`.
2. Checks every resolved IP against the deny list (RFC1918, loopback, link-local,
   unique-local, multicast, unspecified, plus IPv4-mapped IPv6 forms).
3. Aborts with `ip_blocked` if any resolved IP is denied (if at least one resolved address is
   allowed, it dials the vetted address directly).
4. Connects using the vetted address, preserving TLS SNI for the original hostname.

Policies: `fetch.private_ip_policy` = `block` (default), `allow_all`, or `allow_list`
(`fetch.private_ip_allow_list` lists exact pool bech32 IDs allowed to resolve private IPs).
`fetch.pools_overrides[*].private_ip_policy` can override the policy per pool (for example a
known local test pool). `allow_all` logs a warning once when first used.

## 7. Polling cadence: 432000 seconds (5 days) default for successful pools

Mirrors db-sync default. `poll_interval_seconds` config (default 432000). The daemon runs one
cycle immediately at startup and then ticks on a single `time.Ticker`; each cycle drains all
eligible work in paged batches (discovery query paginated by `batch_size`), and per-pool work
is parallelised by a worker pool sized via `concurrency` with a bounded channel of
`max_inflight`.

**Minimum poll interval per pool**: `min_poll_interval_seconds` (default 60) — even if the
on-chain `pool_update` advances, an existing pool row won't be re-fetched more frequently
than this (the on-chain-change branch of the discovery query checks `last_polled`).

**Failed-pool cadence**: failed pools are retried according to `next_attempt_at`, set by the
failure path to `now() + failed_pool_retry_seconds * 2^(consecutive_failures)` (capped by
`fetch.retry.max_attempts`). This is independent of `poll_interval_seconds`.

## 8. Pool discovery: query on every cycle

Implementation query (with `{schema}` substituted for the configured `schema_name` and
parameter placeholders `$1=poll_interval_seconds`, `$2=batch_size`,
`$3=min_poll_interval_seconds`, `$4=last seen pool_hash.id`):

```sql
WITH latest_pu AS (
  SELECT DISTINCT ON (pu.hash_id)
    pu.id           AS pu_id,
    pu.hash_id      AS pool_hash_id,
    pu.meta_id      AS meta_id
  FROM public.pool_update pu
  WHERE pu.active_epoch_no <= (SELECT MAX(epoch_no) FROM public.epoch_param)
  ORDER BY pu.hash_id, pu.registered_tx_id DESC, pu.cert_index DESC
)
SELECT
  ph.id, lp.pu_id, pmr.id, pmr.url, pmr.hash, ph.view,
  pom.last_polled, pom.last_pool_update_id
FROM latest_pu lp
JOIN public.pool_hash          ph  ON ph.id  = lp.pool_hash_id
JOIN public.pool_metadata_ref  pmr ON pmr.id = lp.meta_id
LEFT JOIN {schema}.pool_offchain_metadata pom ON pom.pool_id = ph.id
WHERE pmr.url IS NOT NULL
  AND ph.id > $4
  AND (
       pom.pool_id IS NULL
    OR (pom.last_pool_update_id IS DISTINCT FROM lp.pu_id
        AND pom.last_polled < now() - make_interval(secs => $3::bigint))
    OR (pom.next_attempt_at IS NULL
        AND pom.last_succeeded_polled_at < now() - make_interval(secs => $1::bigint))
    OR (pom.next_attempt_at IS NOT NULL AND pom.next_attempt_at <= now())
  )
ORDER BY ph.id
LIMIT $2;
```

This naturally re-fetches pools whose URL/hash changed (subject to
`min_poll_interval_seconds`), pools whose successful poll has gone stale, and failed pools
whose backoff has elapsed. The fetcher loops with `afterPoolID` until a short page is
returned. `pool_id_allow_list` / `pool_id_deny_list` filtering is applied in Go after the
query (supporting exact IDs and glob patterns), as is per-pool `enabled` override handling.

## 9. Backoff strategy

Retry state is persisted on the `grest.pool_offchain_metadata` row. After each failed fetch
the daemon calls `MarkPoolAttempted`, which:
- updates `last_polled` and `last_failed_polled_at` to `now()`,
- increments `consecutive_failures`,
- sets `next_attempt_at = now() + base * 2^min(consecutive_failures, max_attempts)` where
  `base = fetch.poll.failed_pool_retry_seconds` (default 60s) and the exponent is capped at
  `fetch.retry.max_attempts` (default 10, SQL caps at 20),
- creates a placeholder row (NULL payload, `is_valid = FALSE`) if no row existed yet.

A successful `UpsertBatch` resets `consecutive_failures = 0`, sets `next_attempt_at = NULL`,
and bumps `last_succeeded_polled_at` to the same time as `last_polled`. Per-attempt failure
details are appended to `grest.pool_offchain_fetch_error`. The in-memory per-pool retry map
is only used for the `/debug/pools` snapshot; `fetch.retry.persist_state` remains reserved
and has no effect.

## 10. Health endpoint (NOT metrics)

A separate `health` module exposes `GET /healthz`, `GET /readyz`, and (gated) `GET /debug/pools`
on a configurable address/port (default `0.0.0.0:8081`). No Prometheus. Returns:
- `/healthz` → 200 OK with `{"status":"ok"}` while the process is alive.
- `/readyz` → 200 OK with `{"status":"ready"}` when the last DB ping is within
  `readyz_db_grace_seconds`; if no DB is wired (e.g. `fetch.enabled = false`) returns 200 with
  `{"status":"ready_no_db"}`; if the last ping is stale and a retry fails, returns 503 with
  `{"status":"degraded","reason":"db_unreachable","last_ping_age_seconds":N}`.
- `/debug/pools` → always registered but returns 404 unless
  `fetch.work_queue.expose_debug_endpoint: true` (can be toggled on SIGHUP). When enabled,
  returns the latest cycle summary plus `recent_failures` (dict with attempts and
  `next_delay_s`).

The user explicitly said no metrics; health only.

## 11. Database access: pgx/v5 + pgxpool

Binary protocol, connection pool (`pgxpool`), statement timeout via runtime parameter. No ORM.
The UPSERT uses a temp staging table populated with `COPY` then `INSERT ... ON CONFLICT
(pool_id) DO UPDATE` in one transaction per write batch. Migrations are embedded SQL files
applied by `golang-migrate/v4` with `{schema}` rendered for `schema_name` (default `grest`)
and the `schema_migrations` bookkeeping table pinned to that schema. `KOIOS_MIGRATIONS_DIR`
can override the embedded source for development. `files/grest/rpc/00_cached_tables/` mirrors
the same schema for SQL-script installs; a test (`schema_sync_test.go`) checks they match.

## 12. Configuration file format: YAML

Mirrors db-sync's convention (which uses YAML/JSON via `Yaml.decodeEither'`). Required
fields: `database_url`, `network_name` (mainnet/preprod/preview/dijkstra). Optional
`schema_name` defaults to `grest`; all other fields have safe defaults (see
`specs/pool-meta-fetcher-config/spec.md`). Parsing uses `yaml.v3` with strict known-field
checking, so unknown keys are rejected at startup.

## 13. Deployment artifact

- Single static Go binary (`make build`, ldflags `-s -w -X main.version=...`).
- Multi-stage `Dockerfile` (distroless `static:nonroot` base, entrypoint `pool-meta-fetcher`).
- systemd unit (`systemd/koios-pool-meta-fetcher.service`) with `Restart=on-failure` and
  `ExecReload=/bin/kill -HUP $MAINPID`.
- CI: `.github/workflows/pool-meta-fetcher.yml` runs go vet/build/tests (unit and Postgres
  integration) and a Docker build cache check; `.github/workflows/pool-meta-fetcher-binaries.yml`
  builds static `x86_64`/`aarch64` archives on push to `main` and manual dispatch and uploads
  them as workflow artifacts (no container registry push currently).
- `--migrate-only` applies migrations and exits; the daemon otherwise applies them at startup.

## 14. Rollout ordering

1. Deploy the SQL files in `files/grest/rpc/00_cached_tables/` and the updated pool RPCs
   (plus `db-scripts/basics.sql` for the `grest_owner` role).
2. Run `koios-pool-meta-fetcher`; it applies its embedded migrations and populates
   `grest.pool_offchain_metadata` on the first cycle.
3. Ensure db-sync has `insert_options.offchain_pool_data: disable` so db-sync's own
   off-chain tables are not populated/created.
4. Optionally schedule `files/grest/cron/jobs/pool-offchain-fetch-error-prune.sh` (default
   30-day retention) to bound `grest.pool_offchain_fetch_error`.

No migration or fallback from db-sync's off-chain tables is required; they are not part
of this deployment.

## 15. Painpoints of db-sync SMASH fetcher — addressed by which config knob

Every row is a concrete operator pain observed in production with `cardano-db-sync`
13.7.x's off-chain fetcher, paired with the new config knob that fixes it. The right-hand
column deliberately *over-engineers* the surface area on purpose — we are not bound by the
SMASH constraints anymore and want operators to have full control.

| # | Painpoint in db-sync/SMASH | Reference | Knob in `specs/pool-meta-fetcher-config` |
|---|---|---|---|
| P1 | Body size hardcoded to 512 B, rejecting large valid metadata | `OffChain/Http.hs:82` | `fetch.validation.max_body_bytes` (default 524288, ceiling 5242880), enforced at fetch time |
| P2 | Content-Type allowlist is hardcoded with no way to extend | `OffChain/Http.hs:201-209` | `fetch.validation.allowed_content_types` (list) + `fetch.validation.allow_text_html_with_brace` |
| P3 | Successful pools cycle every `poll_interval_seconds` (default 432000 = 5 days, matching Cardano mainnet epoch cadence). Failed pools get a fast retry cadence via `failed_pool_retry_seconds` (default 60s), with exponential backoff per row. | `OffChain.hs:308` | `fetch.poll_interval_seconds` + `fetch.poll.min_poll_interval_seconds` + `fetch.poll.failed_pool_retry_seconds` + per-row `next_attempt_at` in `grest.pool_offchain_metadata` |
| P4 | Backoff curve is hand-coded in Haskell; can't tune `30 + 2^n * 60` | `OffChain/FetchQueue.hs:30-35` | `fetch.poll.failed_pool_retry_seconds` (base for `next_attempt_at = now() + base * 2^n`) + `fetch.retry.max_attempts` (default 10, caps exponent) |
| P5 | No HTTP timeout configured; relies on http-client default (~30s) | `OffChain/Http.hs:84` | `fetch.http.timeout_seconds`, `fetch.http.connect_timeout_seconds` |
| P6 | User-Agent fixed and unmemorable (`cardano-db-sync/...`) | `OffChain/Http.hs:73` | `fetch.http.user_agent` (default `koios-pool-meta-fetcher/dev`) |
| P7 | Batch size hardcoded to 100 work items per cycle | `OffChain.hs:92` | `fetch.work_queue.batch_size`, `fetch.work_queue.max_inflight` |
| P8 | Concurrency is 1 thread (single `runFetchOffChainPoolThread`) | `DbSync.hs:257-266` | `fetch.work_queue.concurrency` (default 16) |
| P9 | `--allow-private-offchain-urls` is global; cannot allow per-pool | doc/command-line-options.md:15 | `fetch.private_ip_policy` (`block` \| `allow_all` \| `allow_list`) + `fetch.private_ip_allow_list` + per-pool `pools_overrides[*].private_ip_policy` |
| P10 | No min-body check; HTTP 200 + 0-byte body counts as success | (implicit) | `fetch.validation.min_body_bytes` |
| P11 | No JSON structural validation; trusts SPO to send valid CIP-6 | (implicit) | `fetch.validation.json.required_fields`, `fetch.validation.json.max_depth`, `fetch.validation.json.max_string_length`, `fetch.validation.json.max_keys_per_object`, `fetch.validation.json.max_array_length`, `fetch.validation.json.allow_additional_fields` |
| P12 | Hash mismatch is silently logged; no operator-visible counter | `OffChain/Http.hs:60-71` | `fetch.validation.hash.log_mismatches` info log (deduplicated per cycle) + `grest.pool_offchain_fetch_error` audit rows + per-cycle summary (`succeeded`, `failed`, `skipped`, `duration_ms`) |
| P13 | No way to exclude known-problematic pools from the work queue | (absent) | `fetch.work_queue.pool_id_allow_list` / `pool_id_deny_list` (bech32 IDs; globs accepted) |
| P14 | No per-pool override (e.g., longer timeout for one specific pool) | (absent) | `fetch.pools_overrides` — list of `{match, overrides: {...}}` (keys: max_body_bytes, timeout_seconds, user_agent, private_ip_policy, enabled) |
| P15 | All-or-nothing disabled via single config key | `Config/Types.hs:190-208` | `fetch.enabled` (bool, restart-required soft disable; health server keeps running) + per-pool `enabled` override |
| P16 | Hash algorithm hardcoded to Blake2b-256 with no migration path | `OffChain/Http.hs:60` | `fetch.validation.hash.algorithm` (`blake2b-256` default; `none` disables) |
| P17 | Failed-fetch retry counter is persisted *per pool* in db-sync; couples retry state to db schema | `OffChain/FetchQueue.hs:25-35` | Retry state persisted per row in `grest.pool_offchain_metadata` (`consecutive_failures`, `next_attempt_at`, last success/failure timestamps); `fetch.retry.persist_state` reserved/no-op |
| P18 | SMASH's own policy endpoints (`/delist`, `/tickers`) are part of the same service surface, hard to disable | `cardano-smash-server/src/Cardano/SMASH/Server/Api.hs:96-119` | **Removed entirely**. This proposal does not implement SMASH. Operators needing delisting use other tooling. |
| P19 | No way to override the body cap **per pool** | (absent) | `fetch.pools_overrides[*].overrides.max_body_bytes` |
| P20 | Successful fetch does NOT store the hash, only the JSON round-trip | `OffChain/Http.hs:78` | DB column `meta_hash` carries the actual fetched hash; daemon computes it unconditionally (unless algorithm is `none`) |
| P21 | `last_offchain_meta_pmr_id` is decoupled from `pool_update.id` | db-sync schema | `last_pool_update_id` in our table is the canonical provenance pointer |
| P22 | Internal worker queue holds up to 1000 entries forever if never drained | `Api.hs:366` | Bounded channel in Go (`make(chan work, max_inflight)`); never blocks the producer indefinitely |
| P23 | No way to throttle DB writes; bulk insert every 10k blocks | `Block.hs:140-146` | Per-cycle batched UPSERT via temp table + COPY; configurable `fetch.work_queue.write_batch_size` |
| P24 | No observability of which pools are currently in retry backoff | (absent) | `/debug/pools` endpoint (optional, behind `fetch.work_queue.expose_debug_endpoint: true`) — returns latest cycle + `recent_failures` |
| P25 | Migrations not declarative; locked to db-sync release schedule | schema/ | golang-migrate with embedded versioned SQL files; SQL files under `files/grest/rpc/00_cached_tables/` mirror the schema; integration test applies migrations against PostgreSQL and `schema_sync_test` checks RPC SQL matches |
| P26 | Single config key `offchain_pool_data: disable` requires db-sync restart | config docs | Separate daemon with YAML config; most `fetch.*` tunables reload on SIGHUP without restart (database, health, network, schema and `fetch.enabled` still need a restart) |

This matrix IS the user-facing value proposition. The user already said the upstream issues
"hasn't worked out well" — these are the concrete things we now get to fix.

## 16. Resolved decisions (from brainstorm)

- **C1 (poll/queue sizing)**: defaults match `config.go` / `pool-meta-fetcher-config/spec.md`
  (poll 432000s, min poll 60s, failed retry 60s, concurrency 16, batch_size 100,
  max_inflight 200, write_batch_size 50). The Go implementation does not hardcode these
  outside the defaults table — every value is expressible in YAML.
- **C2 (size/JSON validation)**: defaults locked, hard ceiling 5 MiB (`5242880`).
- **C3 (deny_list/retry/match style)**: deny_list warn at 100 entries; default
  match_style = `exact`; retry state persisted in DB row columns (not in-memory only);
  `fetch.retry.persist_state` is reserved/no-op in v1.
- **C4 (hash behaviour)**: **major change**. The `meta_hash_match` column on
  `grest.pool_info` is REMOVED. No live-verification surface is added to any public RPC.
  The `meta_hash` DB column is retained (low cost, useful for ops) but consumers compare
  against `pmr.hash` themselves if they want. The `fetch.validation.hash.enforce_match`
  knob is replaced by `fetch.validation.hash.log_mismatches` (default `true`) — purely
  informational logging.
- **C5 (/debug/pools exposure)**: not registered when `expose_debug_endpoint = false` —
  probe gets 404 (safe); endpoint is always bound and the handler toggles at runtime.
- **C6 (additions)**: no backoff jitter, no syslog/journald destination, no per-network
  overrides, no TLS client cert, no total-table-size cap.
- **C7 (schema isolation)**: `schema_name` (default `grest`) scopes migrations and all
  table references, so a test/staging daemon can use e.g. `gresttmp` without touching
  `grest` or `public`.
- **C8 (roles)**: `grest_owner` is created in `db-scripts/basics.sql` and idempotently in
  migrations; `web_anon` gets SELECT, `grest_owner` gets write access on the daemon tables.

### Remaining open questions (smaller, can be deferred)

1. **Body size cap**: enforced at fetch time from `fetch.validation.max_body_bytes`; the
   live table stores parsed `meta_json` + `meta_hash`, not raw bytes, so no DB CHECK is needed.
2. **Bcrypt for `application_users.csv`**: SMASH uses cleartext + comparison. We're
   not re-implementing SMASH auth — n/a.
