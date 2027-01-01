# Capability: pool-offchain-fetcher

## Purpose

A long-running Go daemon (`koios-pool-meta-fetcher`) that periodically fetches the
off-chain metadata JSON declared by each Cardano stake pool's most recent registration
certificate, validates it against configurable rules (size, content-type, JSON shape,
hash), and upserts the result into `grest.pool_offchain_metadata`. Written in Go to
remove the operational friction of `cardano-smash-server` (Haskell, hardcoded limits,
SMASH policy baggage, no per-pool tuning).

## Requirements

### Requirement: process-lifecycle

The daemon SHALL:
- read its config from `--config PATH` (default `$CNODE_HOME/priv/pool-meta-fetcher.yaml`
  when `CNODE_HOME` is set, otherwise `/etc/koios/pool-meta-fetcher.yaml`),
- support `--migrate-only` to apply schema migrations and exit,
- validate the config (see `pool-meta-fetcher-config` capability) and exit with code 2 on
  failure,
- start the health HTTP server before connecting to the database,
- connect the DB pool (exit code 3 on failure) and apply embedded migrations to the
  configured `schema_name` (unless `--migrate-only`),
- if `fetch.enabled` is false, skip DB/migrations/poll loop and wait for SIGINT/SIGTERM
  while the health server keeps running,
- run one poll cycle immediately, then enter the ticker loop,
- respond to SIGINT / SIGTERM with a graceful shutdown (see Requirement: graceful-shutdown),
- handle SIGHUP by re-reading the config from disk and applying tunables (see
  Requirement: live-reload).

#### Scenario: clean startup
- **WHEN** the daemon is launched with a valid config and a reachable database
- **THEN** it applies migrations, logs `event=entering_fetch_loop`, runs the first cycle
  immediately, and `/readyz` returns 200 OK with body `{"status":"ready"}`

#### Scenario: invalid config
- **WHEN** the daemon is launched with `--config /nonexistent.yaml`
- **THEN** it logs `level=error event=config_load_failed` and exits with code 2 within 1 second

#### Scenario: disabled fetching
- **WHEN** `fetch.enabled: false`
- **THEN** the daemon logs `event=fetch_disabled_by_config`, does not open the DB pool, and
  waits for SIGINT/SIGTERM; `/healthz` returns 200 OK and `/readyz` returns 200 with
  `{"status":"ready_no_db"}`

### Requirement: poll-cycle

The daemon SHALL loop on a fixed cadence (`fetch.poll_interval_seconds`, default 432000),
running one cycle at startup and then once per tick. Each cycle SHALL:
1. Page through the work-queue query (see Requirement: pool-discovery) with
   `fetch.work_queue.batch_size` until a short page or context cancellation, applying
   allow/deny/per-pool-enabled filters in Go.
2. Dispatch each page's work items through a bounded channel of capacity
   `fetch.work_queue.max_inflight` to `fetch.work_queue.concurrency` workers, performing
   HTTP GET, validators, and producing a result.
3. Upsert successful results in batches of `fetch.work_queue.write_batch_size` via
   `UpsertBatch` (temp staging table + COPY + ON CONFLICT in one transaction per batch).
4. Record failed attempts (`MarkPoolAttempted`) and append failure rows to
   `pool_offchain_fetch_error` as they occur; results whose upsert failed are also marked failed.
5. Emit a structured `event=cycle_summary` log line at end of cycle with:
   `succeeded`, `failed`, `skipped`, `duration_ms` (integer counters).

#### Scenario: high queue
- **WHEN** the work-queue query returns 500 rows and `batch_size = 100`, `concurrency = 16`
- **THEN** discovery pages through all 500 rows, each page is processed by 16 workers with
  no more than `max_inflight` work items queued, and successful results are written in
  `write_batch_size` batches

### Requirement: pool-discovery

On each cycle, the daemon SHALL execute (with `{schema}` substituted for the configured
schema name; `$1=poll_interval_seconds`, `$2=batch_size`, `$3=min_poll_interval_seconds`,
`$4=last seen pool_hash.id`):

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
  ph.id,
  lp.pu_id,
  pmr.id,
  pmr.url,
  pmr.hash,
  ph.view,
  pom.last_polled,
  pom.last_pool_update_id
FROM latest_pu lp
JOIN public.pool_hash          ph  ON ph.id  = lp.pool_hash_id
JOIN public.pool_metadata_ref  pmr ON pmr.id = lp.meta_id
LEFT JOIN {schema}.pool_offchain_metadata pom ON pom.pool_id = ph.id
WHERE pmr.url IS NOT NULL
  AND ph.id > $4
  AND (
       pom.pool_id IS NULL                                                   -- brand-new pool
    OR (pom.last_pool_update_id IS DISTINCT FROM lp.pu_id
        AND pom.last_polled < now() - make_interval(secs => $3::bigint))     -- on-chain change (honoring min_poll_interval)
    OR (pom.next_attempt_at IS NULL
        AND pom.last_succeeded_polled_at < now() - make_interval(secs => $1::bigint)) -- stale success
    OR (pom.next_attempt_at IS NOT NULL AND pom.next_attempt_at <= now())    -- failure backoff elapsed
  )
ORDER BY ph.id
LIMIT $2;
```

`ph.view` (bech32 pool ID) is returned so the fetcher can apply allow/deny lists and
per-pool overrides against the human-meaningful identifier. Paging advances `$4` to the last
returned `ph.id`.

The discovery query separates the three predicates deliberately:
- **On-chain change**: `last_pool_update_id` differs and the last poll is older than
  `min_poll_interval_seconds`.
- **Successful-path stale refresh**: `last_succeeded_polled_at` is older than
  `poll_interval_seconds` (and `next_attempt_at` is NULL).
- **Failure-path retry**: `next_attempt_at <= now()`, scheduled by the failure path per
  the exponential backoff.

#### Scenario: brand-new pool
- **WHEN** a pool's most recent pool_update is at the canonical `pu.id` and no row exists
  in `grest.pool_offchain_metadata` for it
- **THEN** it appears in the work queue

#### Scenario: recently fetched pool, no chain change
- **WHEN** a pool's `last_succeeded_polled_at` is less than `poll_interval_seconds` ago and
  `last_pool_update_id` matches the latest pool_update id and `next_attempt_at IS NULL`
- **THEN** it is NOT in the work queue

#### Scenario: SPO changed their URL
- **WHEN** a pool submits a new pool_update with a new `meta_id` and its `last_polled` is
  at least `min_poll_interval_seconds` old
- **THEN** `last_pool_update_id` differs from `pu.id`, so the pool appears in the work queue

#### Scenario: SPO update inside minimum interval
- **WHEN** a pool submits a new pool_update less than `min_poll_interval_seconds` after its
  last poll
- **THEN** the on-chain-change predicate is false until the interval passes, so the pool is
  not re-fetched yet

#### Scenario: failed pool inside backoff window
- **WHEN** a pool has `consecutive_failures = 3` and `next_attempt_at` is in the future
- **THEN** it is NOT in the work queue (backoff window is in effect)

### Requirement: pool-filtering

After discovery, the fetcher SHALL filter work items in Go using:
- `fetch.work_queue.pool_id_allow_list` (empty = all pools eligible; exact or glob match),
- `fetch.work_queue.pool_id_deny_list` (applied after allow; deny wins; exact or glob match),
- matching `fetch.pools_overrides[*].overrides.enabled` (false excludes that pool).

Matching is case-insensitive; glob detection uses `*`, `?` or `[` and `path.Match`.
Filtered-out items count toward the cycle `skipped` counter.

#### Scenario: deny list excludes pool
- **WHEN** a pool matches `pool_id_deny_list`
- **THEN** it is counted as skipped and never requested

### Requirement: hash-capture-informational

For each pool in the work queue, the daemon SHALL:
1. Download the URL declared in `pool_metadata_ref.url` via HTTPS GET (with per-request timeout).
2. Validate size, content-type and JSON shape (see `pool-meta-fetcher-config`).
3. Compute `blake2b_256(raw_response_body)` using `golang.org/x/crypto/blake2b` Size=256
   (unless `fetch.validation.hash.algorithm` is `"none"`, in which case `meta_hash` is NULL).
4. Store the computed `meta_hash` in the corresponding row column, regardless of whether
   it equals the on-chain declared hash; store the parsed JSON round-tripped through
   `json.Marshal` in `meta_json`.
5. If `fetch.validation.hash.log_mismatches: true`, log mismatches as an informational
   event (`event=hash_mismatch` with `pool_id`, `url`, `declared_hash`, `actual_hash`) ONCE
   per cycle per pool (deduplicated).
6. There is NO live-verification column in the public RPC API. Consumers wanting to
   compare fetched vs declared hash do so themselves by JOINing
   `pom.meta_hash = pmr.hash` through `last_pool_update_id`.

#### Scenario: hash mismatch is informational, not a gate
- **WHEN** the downloaded bytes' Blake2b-256 hash differs from `pool_metadata_ref.hash`
  AND all other validators pass
- **THEN** the row IS upserted with `meta_hash = actual_hash` and `is_valid = TRUE`.
  An info-level hash_mismatch event is emitted (deduplicated per cycle).

#### Scenario: body too large
- **WHEN** response body exceeds the effective `max_body_bytes` (global or per-pool override)
- **THEN** the daemon does NOT upsert; records a `size_violation` failure in
  `pool_offchain_fetch_error`; increments per-pool retry state

#### Scenario: malformed JSON
- **WHEN** JSON decoding fails
- **THEN** the daemon does NOT upsert; records a `json_validation` failure in
  `pool_offchain_fetch_error`; increments per-pool retry state

### Requirement: connection-security

The daemon SHALL:
- Block outgoing HTTPS connections to **any** of the following when the effective policy is
  `block`:
  - IPv4 RFC1918 (10/8, 172.16/12, 192.168/16)
  - IPv4 loopback (127/8), link-local (169.254/16), 0/8, and multicast/broadcast (224/4+)
  - IPv6 loopback (::1), unspecified (::), link-local (fe80::/10), unique-local
    (fc00::/7), multicast (ff00::/8)
  - IPv4-mapped IPv6 addresses equivalent to the above
- Implement blocking at connect time via a custom `http.Transport.DialContext` that:
  1. Resolves the URL host via `net.DefaultResolver`.
  2. Checks resolved IPs against the deny list.
  3. Picks an allowed resolved address (aborts with `ip_blocked` if none).
  4. Connects using the vetted address (DNS-rebind safe) while preserving TLS SNI/hostname.
- Support `fetch.private_ip_policy` = `block` (default), `allow_all` (warning once when
  first used), and `allow_list` (exact pool bech32 IDs exempt). Per-pool
  `pools_overrides[*].overrides.private_ip_policy` can override the policy for that pool.
- Verify TLS certificates by default; `fetch.http.skip_tls_verify: true` allowed only for
  testing (daemon logs a `level=warn event=tls_verify_disabled` once at startup).
- Apply a per-request HTTP timeout (`fetch.http.timeout_seconds`, default 30) and a
  separate connect timeout (`fetch.http.connect_timeout_seconds`, default 10).
- Enforce `fetch.http.max_redirects` and block cross-host redirects unless
  `fetch.validation.follow_cross_host_redirects: true`.

#### Scenario: private IP rejected
- **WHEN** the URL host resolves to `127.0.0.1` and effective policy is `block`
- **THEN** the daemon aborts the request before any TCP connect, classifies the
  error as `ip_blocked`, and persists a row to `{schema}.pool_offchain_fetch_error`
  with `error_class = 'ip_blocked'`. The per-pool retry state is incremented and
  the next attempt is scheduled per the retry-policy curve.

#### Scenario: DNS rebind attempt
- **WHEN** a host resolves to `93.184.216.34` at the API check and `127.0.0.1` at connect
  time
- **THEN** the daemon catches the second resolution inside `DialContext`, detects
  `127.0.0.1` is private, and aborts

#### Scenario: cross-host redirect blocked
- **WHEN** a pool URL redirects to a different host and
  `follow_cross_host_redirects: false`
- **THEN** the redirect policy aborts the request and it is recorded as a fetch failure

### Requirement: graceful-shutdown

The daemon SHALL handle SIGINT / SIGTERM by:
1. Cancelling the root context, which stops new ticks and cancels in-flight work via the
   cycle/request context. Uncommitted batches are discarded and re-picked by discovery.
2. Waiting for the SIGHUP goroutine to stop.
3. Closing the database connection pool.
4. Stopping the health HTTP server with a bounded timeout.
5. Exiting with code 0.

### Requirement: health-endpoints

The daemon SHALL expose on `fetch.health.listen_addr:fetch.health.listen_port`:
- `GET /healthz` — always 200 OK with body `{"status":"ok"}` while the process is alive.
- `GET /readyz` — 200 OK with `{"status":"ready"}` if the last DB ping succeeded within
  `fetch.health.readyz_db_grace_seconds`; 200 OK with `{"status":"ready_no_db"}` when no
  DB ping function is wired (e.g. `fetch.enabled = false`); else 503 with body
  `{"status":"degraded","reason":"db_unreachable","last_ping_age_seconds":N}` (a stale
  ping is retried before returning 503).
- `GET /debug/pools` — always registered but returns 404 unless
  `fetch.work_queue.expose_debug_endpoint: true` (toggles at runtime on SIGHUP). When
  enabled, returns JSON with `last_cycle_at`, `succeeded`, `failed`, `skipped`,
  `duration_ms`, and `recent_failures` (per-pool retry state with `pool_id`, `attempts`
  and `next_delay_s`). The 404 response when disabled prevents the route from leaking
  existence.

#### Scenario: database unreachable
- **WHEN** the most recent DB ping is older than `readyz_db_grace_seconds` and the retry fails
- **THEN** `/readyz` returns 503

#### Scenario: debug endpoint disabled
- **WHEN** `expose_debug_endpoint` is false and `GET /debug/pools` is requested
- **THEN** the response is 404

### Requirement: live-reload

The daemon SHALL handle SIGHUP by:
1. Re-reading and re-validating the config file from disk (on failure it logs
   `event=reload_failed` and keeps the old config).
2. Applying reloadable tunables: `poll_interval_seconds` (replaces the ticker),
   `min_poll_interval_seconds`, `failed_pool_retry_seconds`, `concurrency`,
   `batch_size`, `max_inflight`, `write_batch_size`, `expose_debug_endpoint`,
   `pool_id_allow_list` / `pool_id_deny_list`, all `fetch.http.*` knobs,
   all `fetch.validation.*` knobs, `fetch.private_ip_policy`,
   `fetch.private_ip_allow_list`, `fetch.retry.max_attempts`,
   `fetch.pools_overrides` / `fetch.pools_overrides_match_style`, and all `logging.*`
   knobs. HTTP/validation/IP-policy changes rebuild the runtime client/pool fetcher.
3. Logging a diff of changed values: `event=config_reloaded changed=[...] skipped=[...]`.
4. NOT applying tunables that require a restart: `database_url`, `database.*`,
   `health.*`, `network_name`, `schema_name`, `fetch.enabled`. Changed non-reloadable
   fields are reported with `event=config_reload_skipped reason=non_reloadable_field
   field=<name>`.

#### Scenario: SIGHUP with valid updated config
- **WHEN** the daemon is running and the operator updates `poll_interval_seconds: 300 →
  600` in the config file and sends SIGHUP
- **THEN** the ticker is replaced so the next tick uses 600 seconds, and the daemon logs
  `event=config_reloaded` with the changed field

### Requirement: retry-policy

The daemon SHALL implement per-pool retry counters persisted in
`grest.pool_offchain_metadata.consecutive_failures`. After each failed fetch the daemon
calls `MarkPoolAttempted`, which sets `next_attempt_at = now() + base * 2^n`, where
`base = fetch.poll.failed_pool_retry_seconds` (default 60 s) and `n` is the pre-increment
`consecutive_failures` value (so the first failure schedules `base * 2^0 = base`, the
second `base * 2^1`, etc.).

The exponent is clamped to `max_attempts` (`fetch.retry.max_attempts`, default 10; the SQL
implementation additionally caps at 20), so the maximum delay is `base * 2^max_attempts`
(~17 hours at defaults). The discovery query picks the pool back up when
`next_attempt_at <= now()`. A successful fetch (`UpsertBatch`) resets
`consecutive_failures = 0` and `next_attempt_at = NULL`, returning the pool to the normal
`poll_interval_seconds` cadence. The fetcher also keeps an in-memory retry map for the
`/debug/pools` snapshot; it resets on process restart while DB retry state persists.

`MarkPoolAttempted` is an UPSERT: if no row exists yet (brand-new pool whose first attempt
failed), it creates a placeholder row with the URL but NULL `meta_hash` / `meta_json` and
`is_valid = FALSE`. An existing row keeps its last known-good payload and URL; only the
failure timestamps, counter and `next_attempt_at` change. A subsequent successful fetch
fills the payload and flips `is_valid` to TRUE via `UpsertBatch`. See
`pool-offchain-metadata-cache` §schema for the full placeholder-row contract.

#### Scenario: pool fails 3 times then succeeds
- **WHEN** pool X fails 3 consecutive fetches then succeeds on the 4th, with
  `failed_pool_retry_seconds = 60` and `max_attempts = 10`
- **THEN** the backoff delays were 60s, 120s, 240s (n=0,1,2). If the first failure created
  a placeholder row in `grest.pool_offchain_metadata` (`meta_hash`/`meta_json` NULL,
  `is_valid = FALSE`), the 4th successful fetch populates the payload and sets
  `is_valid = TRUE`, `consecutive_failures = 0`, `next_attempt_at = NULL` via `UpsertBatch`.

### Requirement: per-pool-overrides

The daemon SHALL support `fetch.pools_overrides` (list of `{match, overrides}` records)
for fine-tuning individual pools. Supported override keys per pool:
- `max_body_bytes`
- `timeout_seconds`
- `user_agent`
- `private_ip_policy` (override global)
- `enabled` (boolean — override global `fetch.enabled` for the work filter)

Matching is case-insensitive exact string or `path.Match` glob depending on
`fetch.pools_overrides_match_style`; later matching records win.

#### Scenario: matched override applied
- **WHEN** `pools_overrides` contains
  `{match: "pool1abc...exact_bech32", overrides: {max_body_bytes: 1048576}}`
- **THEN** pool `pool1abc...` accepts bodies up to 1 MiB; all other pools use the
  global default

#### Scenario: disabled override skips pool
- **WHEN** a matching override contains `enabled: false`
- **THEN** the pool is filtered out of the cycle's work (counted as skipped)

### Requirement: schema-management

The daemon SHALL apply embedded SQL migrations (using `golang-migrate/v4`) on startup, or
apply and exit when `--migrate-only` is passed. All `{schema}` tokens and `grest.` table
prefixes in the migration SQL SHALL be rendered with the configured `schema_name`
(default `grest`). The `schema_migrations` bookkeeping table SHALL live in the configured
schema, not `public`. `KOIOS_MIGRATIONS_DIR` MAY override the embedded migration directory
for development. The SQL files in `files/grest/rpc/00_cached_tables/` SHALL mirror the
resulting schema (enforced by a test).

#### Scenario: staging schema
- **WHEN** the config sets `schema_name: gresttmp`
- **THEN** the daemon creates/uses `gresttmp.pool_offchain_metadata`,
  `gresttmp.pool_offchain_fetch_error` and `gresttmp.schema_migrations` without modifying
  the `grest` or `public` schemas

### Requirement: deployment-artifacts

The repository SHALL provide:
- a Go Makefile with `build`, `test`, `test-race`, `lint`, `fmt`, `vet`, `docker`, `run`,
  `migrate`, `install`, `uninstall` targets,
- a multi-stage distroless `Dockerfile` running as `nonroot`,
- a systemd unit (`systemd/koios-pool-meta-fetcher.service`) supporting SIGHUP reload,
- CI workflows running unit and PostgreSQL-backed integration tests and building static
  Linux `x86_64`/`aarch64` binary archives.
