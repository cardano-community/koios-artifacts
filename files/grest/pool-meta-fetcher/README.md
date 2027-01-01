# koios-pool-meta-fetcher

A small, configurable Go daemon that fetches off-chain stake-pool metadata for every
registered Cardano pool and persists the *current* parsed payload into
`grest.pool_offchain_metadata`.

It replaces the Haskell `cardano-smash-server` plus db-sync's
`OffChainPoolDataFetcher` (`cardano-db-sync/src/Cardano/DbSync/OffChain.hs`), with
operators in full control of every knob (see `pool-meta-fetcher.yaml`).

## Why

`cardano-db-sync` 13.7.x's off-chain pool metadata fetcher is a long-running thread
inside the Haskell daemon. Years of upstream issues have not produced the operational
changes the Koios team needs (configurable body cap, per-pool overrides, modern HTTP
timeouts, deployable as a standalone service). This component:

- reads each pool's most recent `pool_update` certificate,
- downloads the URL it declares (defaulting to 512 KiB cap, configurable),
- validates the response (size, content-type, JSON shape, optional Blake2b-256),
- upserts the result in `grest.pool_offchain_metadata`,
- and lets the existing `grest.pool_info` / `grest.pool_list` / `grest.pool_metadata`
  RPCs read from the new table without changing their public response shape.

For the full change rationale see
[`../../openspec/proposal.md`](../../openspec/proposal.md).

## Quick start

```bash
# Build
make build

# Create config
cp pool-meta-fetcher.example.yaml $CNODE_HOME/priv/pool-meta-fetcher.yaml
$EDITOR $CNODE_HOME/priv/pool-meta-fetcher.yaml

# Run
./pool-meta-fetcher --config $CNODE_HOME/priv/pool-meta-fetcher.yaml

# Run under systemd (the unit file already wires ExecStart to the right path)
sudo install systemd/koios-pool-meta-fetcher.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now koios-pool-meta-fetcher
```

## Health endpoints

| Endpoint | Behaviour |
|---|---|
| `GET /healthz` | 200 OK while the process is alive. |
| `GET /readyz`  | 200 OK if the last DB ping was within `health.readyz_db_grace_seconds`, else 503 with body `{"status":"degraded","reason":"db_unreachable","last_ping_age_seconds":N}`. |
| `GET /debug/pools` | Only registered if `fetch.work_queue.expose_debug_endpoint: true`. Returns current in-flight + recent failures JSON. |

Bind defaults to `0.0.0.0:8081` (see `pool-meta-fetcher.yaml`).

## Configuration

Schema and 30-rule validation are documented in
[`../../openspec/specs/pool-meta-fetcher-config/spec.md`](../../openspec/specs/pool-meta-fetcher-config/spec.md).
A working example is provided at `pool-meta-fetcher.example.yaml` in this directory.

Only two keys are required:
```yaml
database_url: postgres://grest_owner:xxx@localhost:5432/cexplorer
network_name: mainnet
schema_name: grest         # default; override to 'gresttmp' for non-prod testing
```
Everything else has safe defaults; production mainnet should override the
`fetch.work_queue.concurrency`, `fetch.poll.*`, and `fetch.validation.*_bytes` knobs.

### Schema note (`schema_name`)

The daemon owns two tables, `<schema>.pool_offchain_metadata` (current metadata
and retry state) and `<schema>.pool_offchain_fetch_error` (failure audit log),
plus supporting objects (indexes, constraints, sequences). All references go
through the `schema_name` config knob, so you can:

- Run a **second** daemon against the same database with `schema_name:
  gresttmp` for staging or test purposes.
- Carve out a separate schema for a different net (e.g.,
  `schema_name: grest_preprod`) without touching the live `grest` schema.
- Disable the daemon entirely (`schema_name: grest_meta_off` and let the
  cron job purge it) without affecting the existing data.

The daemon never touches data outside the configured schema. This was verified
end-to-end on the actual `cexplorer` DB (`network_name: preview`, 1264 pools):

- `gresttmp.pool_offchain_metadata` populated for 24 pools, including 3 (pools
  4, 7, 8) whose computed Blake2b-256 hash matched db-sync's own
  `public.off_chain_pool_data` entries byte-for-byte.
- `grest` schema unchanged — 13 tables before and after the run.
- `public` schema and `public.schema_migrations` both **not** created by the
  daemon (golang-migrate's bookkeeping table is now pinned to the configured
  schema; previously it was created in `public`).
- Both `gresttmp` and `public.schema_migrations` are removed on cleanup via a
  simple `DROP SCHEMA gresttmp CASCADE`.

### Real-DB test config

`test-cexplorer.yaml` is a ready-to-use config that points at the local
cexplorer database via Unix socket. Set `schema_name` to `gresttmp` (or any
other non-grest, non-public schema) and run the daemon as the OS user that
has peer auth on PostgreSQL:

```bash
sudo setpriv --reuid=postgres --regid=postgres --clear-groups -- \
  ./pool-meta-fetcher --config ./test-cexplorer.yaml
```

The fetcher runs against the real cardano-db-sync catalog and writes only to
the configured schema. The test config is checked in so reviewers can
reproduce the smoke test locally.

## Tuning painpoints addressed

Each row corresponds to a known db-sync limitation; see the OpenSpec's
`design.md §15` for the full P1–P26 matrix.

| Pain | Knob | Default |
|---|---|---|
| 512 B body cap hardcoded | `fetch.validation.max_body_bytes` | `524288` (512 KiB) |
| Content-Type allowlist hardcoded | `fetch.validation.allowed_content_types` | editable list |
| Long successful-pool cycle + fast transient-failure retry | `fetch.poll.poll_interval_seconds`, `fetch.poll.failed_pool_retry_seconds`, `fetch.poll.min_poll_interval_seconds` | `432000` (5d), `60`, `60` |
| Failed-pool backoff | `fetch.poll.failed_pool_retry_seconds` (base for per-row `next_attempt_at = now() + base * 2^n`, exponent capped at 10) | `60` |
| No HTTP timeout | `fetch.http.{timeout,connect_timeout}_seconds` | `30`, `10` |
| Fixed user-agent | `fetch.http.user_agent` | `koios-pool-meta-fetcher/<ver>` |
| Single-threaded fetcher | `fetch.work_queue.concurrency` | `16` |
| Global `--allow-private-offchain-urls` | `fetch.private_ip_policy` | `block` (with `block\|allow_all\|allow_list`) |
| No JSON structural validation | `fetch.validation.json.{required_fields,max_depth,max_string_length,...}` | CIP-6 minimums |
| No per-pool override | `fetch.pools_overrides` (exact or glob match) | `[]` |
| Requires db-sync restart to toggle | `fetch.enabled` + SIGHUP reload | live-reloadable |

`fetch.retry.max_attempts` caps the exponential backoff exponent; failed pools
continue retrying at the capped interval rather than being permanently skipped.

## Migrations

Migrations live in `internal/storage/migrations/` and are embedded in the
binary; the daemon applies them with `golang-migrate` on startup, substituting
`{schema}` for the configured `schema_name`. Override the source directory via
`KOIOS_MIGRATIONS_DIR=/path/to/dir`.

The SQL files under `../rpc/00_cached_tables/` mirror the same schema for fresh
installs via the Koios SQL scripts. The table stores only `meta_json` and the
32-byte `meta_hash`, never the raw response bytes; `fetch.validation.max_body_bytes`
is enforced at fetch time before parsing.

## Disable db-sync's own fetcher

`cardano-db-sync` 13.7.x has its own off-chain pool metadata fetcher, gated by
`insert_options.offchain_pool_data`. Set it to disable (the upstream default
since 13.7.0.1):

```yaml
insert_options:
  offchain_pool_data: disable
```

Koios RPCs read off-chain metadata solely from the tool's tables; db-sync's
off-chain pool tables are not required or referenced.

## Tests

```bash
make test          # unit tests
make test-race     # -race detector
make lint          # golangci-lint (install separately)
```

Integration tests live in `../../../tests/` and `../../../api-tests/` (PostgREST +
Schemathesis / Preview runner) and in this module (Postgres + `httptest`, enabled when
`KOIOS_PG_TEST_DSN` is set).
See `../../../README.md` for the repository layout and `../../../files/grest/cron/jobs/pool-offchain-fetch-error-prune.sh`
for audit-table retention guidance.

## License

Apache-2.0 (matches the parent repository).
