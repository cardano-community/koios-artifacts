# Capability: pool-rpc-repointing

## Purpose

Repoint the existing off-chain metadata joins in the pool-related RPCs
(`grest.pool_info`, `grest.pool_list`, `grest.pool_metadata`) from
`public.off_chain_pool_data` to the new `grest.pool_offchain_metadata` table produced
by `pool-offchain-fetcher`. Preserve the public-facing response shape exactly
(`meta_json`, `meta_url`, `meta_hash`, `ticker` columns keep their meaning and types).
**No new columns are added.**

This is the final capability in the rollout chain. See `design.md` §14 for ordering.

## MODIFIED Requirements

### Requirement: grest-pool-info-meta-json-repointed

The function `grest.pool_info(_pool_bech32_ids text[])` SHALL source its `meta_json`
output column by LEFT JOINing `grest.pool_offchain_metadata AS pom ON pom.pool_id =
api.pool_hash_id` (where `api` is the `_all_pool_info` CTE over `grest.pool_info_cache`).
The existing join to `public.off_chain_pool_data` SHALL be removed. A single-value
overload `grest.pool_info(_pool_bech32 text)` delegates to the array form and returns the
same columns and shape.

`meta_url` and `meta_hash` SHALL continue to be sourced from `public.pool_metadata_ref`
JOINed via `public.pool_update` (i.e. reflecting the **on-chain declared** URL/hash,
not what was actually fetched).

When `pom` is NULL (no row for the pool), `meta_json` SHALL be NULL.

#### Scenario: cached metadata
- **WHEN** `_pool_bech32_ids` contains pool X and a row exists in
  `grest.pool_offchain_metadata` for X
- **THEN** the response row for X contains:
  - `meta_url` = `pmr.url` (on-chain declared)
  - `meta_hash` = `pmr.hash` (on-chain declared)
  - `meta_json` = `pom.meta_json` (fetched payload, regardless of hash agreement)

#### Scenario: no cached metadata
- **WHEN** `_pool_bech32_ids` contains pool Y and no row exists in
  `grest.pool_offchain_metadata` for Y
- **THEN** the response row for Y contains:
  - `meta_url` = `pmr.url` (or NULL if pool has never declared one)
  - `meta_hash` = `pmr.hash` (or NULL)
  - `meta_json` = NULL

#### Scenario: response shape compatibility
- **WHEN** an old client from before this change sends the same request
- **THEN** every previously-existing column has the same value and type. No 4xx/5xx
  errors. The response shape is byte-identical to the pre-change shape.

### Requirement: grest-pool-info-no-new-columns

The RETURNS TABLE for `grest.pool_info` SHALL NOT gain any new columns. No rename,
removal, or type change is allowed on existing columns either. The only accepted diff
is the source of `meta_json` (changed from `ocpd.json` to `pom.meta_json`) and the
removal of the `public.off_chain_pool_data` JOIN.

#### Scenario: zero new columns
- **WHEN** the change is applied
- **THEN** `grest.pool_info` returns the same 29 columns in the same order with the
  same types as before

### Requirement: grest-pool-metadata-repointed

The function `grest.pool_metadata(_pool_bech32_ids text[] DEFAULT NULL)` SHALL source
its `meta_json` output column by LEFT JOINing `grest.pool_offchain_metadata AS pom ON
pom.pool_id = ph.id` instead of `public.off_chain_pool_data`.

`meta_url` and `meta_hash` SHALL continue to be sourced from `public.pool_metadata_ref`
for the pool's latest `pool_update` (UNCHANGED). The DISTINCT ON / ORDER BY clauses SHALL
be preserved. No new columns SHALL be added. A single-value overload
`grest.pool_metadata(_pool_bech32 text)` delegates to the array form with the same shape.

#### Scenario: parity with old shape
- **WHEN** `_pool_bech32_ids` is non-NULL
- **THEN** every previously-existing column (`pool_id_bech32`, `meta_url`, `meta_hash`,
  `meta_json`) has the same type and meaning. The DISTINCT ON behaviour (latest
  `pmr.registered_tx_id` first) is preserved.

### Requirement: grest-pool-list-ticker-repointed

`grest.pool_list()` SHALL source the `ticker varchar` column from
`grest.pool_offchain_metadata.meta_json->>'ticker'` (when the row exists) instead of
`public.off_chain_pool_data.ticker_name`. When `pom` is NULL, `ticker` SHALL be NULL.

#### Scenario: ticker from fetched payload
- **WHEN** pool X has a row in `grest.pool_offchain_metadata` and `pom.meta_json` has
  `{"ticker": "ABC", ...}`
- **THEN** the `ticker` column for X equals `'ABC'`

#### Scenario: no cached metadata
- **WHEN** pool Y has no row in `grest.pool_offchain_metadata`
- **THEN** `ticker` for Y is NULL (no longer falling back to `ocpd.ticker_name`)

## REMOVED Requirements

### Requirement: removal-of-public-off-chain-pool-data-joins

After this capability rolls out and the daemon's initial cycle has populated
`grest.pool_offchain_metadata`, no `grest.*` RPC used for **current-state** queries SHALL
reference `public.off_chain_pool_data` in its JOINs. The following files SHALL be updated:

- `files/grest/rpc/pool/pool_info.sql`
- `files/grest/rpc/pool/pool_list.sql`
- `files/grest/rpc/pool/pool_metadata.sql`
- `files/grest/rpc/pool/pool_updates.sql`

#### Scenario: reference check
- **WHEN** the rollout completes
- **THEN** `grep -l 'off_chain_pool_data' files/grest/rpc/pool/pool_info.sql
  files/grest/rpc/pool/pool_list.sql files/grest/rpc/pool/pool_metadata.sql
  files/grest/rpc/pool/pool_updates.sql` returns zero matches

### Requirement: pool-updates-repointed

The function `grest.pool_updates(...)` SHALL source `meta_json` from
`grest.pool_offchain_metadata.meta_json` by joining on
`pom.pool_id = ph.id AND pom.last_pool_update_id = pu.id`. Only the pool's current
registration has cached metadata in the new table; older historical registrations
return NULL unless they are the current update.

#### Scenario: current update returns cached metadata
- **WHEN** `grest.pool_updates(_pool_bech32)` is called and the pool's current
  registration matches a `grest.pool_offchain_metadata` row
- **THEN** `meta_json` equals `grest.pool_offchain_metadata.meta_json`

### Requirement: no-hash-verification-rpc

There SHALL be NO public column in any `grest.*` RPC that surfaces a live
`fetched-vs-declared` hash comparison. Specifically:
- `grest.pool_info` SHALL NOT gain a `meta_hash_match` column (or any equivalent).
- `grest.pool_metadata` SHALL NOT gain a `meta_hash_match` column.
- `grest.pool_list` SHALL NOT gain a `meta_hash_match` column.

If a future capability chooses to expose such a check, it SHALL be a brand-new RPC
(e.g. `grest.pool_metadata_status`) rather than a column addition to existing RPCs.
This deliberate restriction keeps the API surface stable and prevents accidental
coupling of the verification story to the data-fetch story.

#### Scenario: post-rollout api surface
- **WHEN** the rollout is complete
- **THEN** `git diff main -- files/grest/rpc/pool/` shows only changes to source-of-joins
  for `meta_json` / `meta_url` / `meta_hash` / `ticker` columns, with zero new columns
  added to any RETURNS TABLE
