Koios gREST (grest) RPC Functions Documentation

## Overview

This repository contains the PostgreSQL functions that expose the public Koios REST API (via PostgREST) for querying Cardano blockchain data, together with the artifacts that build and test it:

- PostgreSQL functions in the `grest` schema (backend for the Koios API, stateless queries).
- Cached tables and cron jobs that keep derived data fresh.
- `koios-pool-meta-fetcher`, a Go daemon that fetches off-chain stake pool metadata into `grest.pool_offchain_metadata`.
- OpenAPI 3.1 specs generated from `specs/` fragments into `specs/results/`.
- API test suites in `tests/` (endpoint comparisons) and `api-tests/` (deterministic Preview post-deployment runner).

### Key Architecture Principles

- **Stateless Design**: Each PostgREST instance can serve queries independently.
- **Performance Optimized**: Extensive use of cached tables to minimize query time.
- **Data Source**: Queries data from the `public` schema (populated by cardano-db-sync), documented at https://raw.githubusercontent.com/IntersectMBO/cardano-db-sync/13.7.0.1/doc/schema.md. Some functions use the `cardano` schema from the `pg_cardano` extension.
- **CIP Standards**: Implements CIP-5, CIP-67, CIP-88, CIP-129 and governance CIP-1694/Dijkstra-era behavior for address, asset, pool and governance standards.

---

## Directory Structure

```text
.github/workflows/              # CI: pool-meta-fetcher tests/binaries, Preview API tests
api-tests/                      # Deterministic Preview API runner, case manifest and runner tests
files/grest/
├── cron/jobs/                  # Cron scripts for cache, registry, epoch, parameter and prune updates
├── pool-meta-fetcher/          # Go daemon for off-chain pool metadata
├── rpc/
│   ├── 000_utilities/          # Helper functions (CIP conversions, validators)
│   ├── 00_cached_tables/       # Performance cache tables and update functions
│   ├── 01_blockchain/          # Basic blockchain info (tip, genesis, totals)
│   ├── 02_indexes/             # Additional database indexes
│   ├── account/                # Stake account queries
│   ├── address/                # Payment address queries
│   ├── assets/                 # Native asset (NFT/FT) queries
│   ├── blocks/                 # Block information queries
│   ├── db-scripts/             # Database initialization scripts
│   ├── epoch/                  # Epoch information queries
│   ├── governance/             # Governance (DRep, Committee, Proposals)
│   ├── pool/                   # Stake pool queries
│   ├── script/                 # Smart contract script queries
│   └── transactions/           # Transaction queries
└── utils/                      # Frontend utility JS snippets
openspec/                       # Proposal, design, tasks and capability specs for grest changes
specs/
├── results/                    # Generated network-specific openapi specs + gresturlmap
│   ├── koiosapi-mainnet.yaml
│   ├── koiosapi-preview.yaml
│   ├── koiosapi-preprod.yaml
│   └── gresturlmap
├── fragments/                  # Domain-split source fragments (paths, schemas, parameters, etc.)
├── examples/fixtures.yaml      # Per-network example values for parameters and request bodies
├── template.yaml               # OpenAPI skeleton merged by createspecs.py
├── networks.yaml               # Network registry and output file mapping
├── createspecs.py              # Python program to merge fragments and generate results/
└── README.md                   # Contributor guide for maintaining specs
tests/                          # Pytest endpoint tests, Schemathesis helpers and design notes
topology/                       # Topology files of public Koios nodes
```

---

## 000_utilities

Utility functions for Cardano address/credential conversions and validations.

### CIP-129 Functions

CIP-129 defines new bech32 prefixes for Constitutional Committee and DRep credentials.

| Function | Description |
|----------|-------------|
| `grest.cip129_cc_hot_to_hex()` | Converts CC Hot Credential to hex |
| `grest.cip129_cc_hot_has_script()` | Checks if CC Hot credential is a script |
| `grest.cip129_hex_to_cc_hot()` | Converts hex to CC Hot credential |
| `grest.cip129_cc_cold_to_hex()` | Converts CC Cold Credential to hex |
| `grest.cip129_cc_cold_has_script()` | Checks if CC Cold credential is a script |
| `grest.cip129_hex_to_cc_cold()` | Converts hex to CC Cold credential |
| `grest.cip129_drep_id_to_hex()` | Converts DRep ID to hex |
| `grest.cip129_drep_id_has_script()` | Checks if DRep ID is a script |
| `grest.cip129_hex_to_drep_id()` | Converts hex to DRep ID |
| `grest.cip129_from_gov_action_id()` | Parses Governance Action ID |
| `grest.cip129_to_gov_action_id()` | Creates Governance Action ID |

### CIP-5 Functions

Standard bech32 address prefixes (CIP-0005).

| Function | Description |
|----------|-------------|
| `grest.cip5_hex_to_stake_addr()` | Converts hex to stake address |

### CIP-67 Functions

Asset name labeling standard for NFT/FT classification.

| Function | Description |
|----------|-------------|
| `grest.cip67_label()` | Returns CIP-67 label (100, 222, 333, 444, 500) |
| `grest.cip67_strip_label()` | Strips CIP-67 label prefix from asset name |

### CIP-88 Functions

Pool key registration metadata (verified with `pg_cardano` 1.2.3 or newer).

| Function | Description |
|----------|-------------|
| `grest.cip88_pool_key_registration(_tx_metadata_id bigint)` | Returns verified pool id, nonce and calidus key from a CIP-88 metadata row |

### Other Utilities

| Function | Description |
|----------|-------------|
| `grest.cli_protocol_params()` | Returns current protocol parameters fetched by cron from cardano-cli |
| `grest.is_dangling_delegation()` | Checks if delegation is invalidated by pool retirement |
| `grest.pv10_first_tx_id()` | First transaction of the first epoch at protocol 10 or later |
| `grest.is_drep_delegation_removed()` | Checks if a vote delegation was removed by the protocol 10 ledger state rebuild |
| `grest.has_security_param()` | Validates gov action contains security parameters |
| `grest.pg_cardano_version()` | Returns pg_cardano extension version |
| `grest.tx_output_from_tables()` | Returns an output from db-sync tables in the decoder's form, for transactions without stored bytes |

---

## 00_cached_tables

Performance-critical cached tables that store pre-computed data for fast queries.

### Cache Tables

| Table | Description |
|-------|-------------|
| `grest.epoch_active_stake_cache` | Total active stake per epoch |
| `grest.asset_cache_control` | Controlled list of tracked policies |
| `grest.asset_tx_out_cache` | Cached asset UTXO data |
| `grest.asset_info_cache` | Asset metadata (supply, mint count, burn count) |
| `grest.asset_registry_cache` | Token registry metadata |
| `grest.epoch_info_cache` | Epoch statistics (fees, rewards, tx count) |
| `grest.pool_history_cache` | Historical pool performance data |
| `grest.pool_info_cache` | Current pool parameters and status |
| `grest.pool_offchain_metadata` | Current off-chain pool metadata and retry state |
| `grest.pool_offchain_fetch_error` | Audit log of failed off-chain metadata fetches |
| `grest.stake_distribution_cache` | Account stake distribution |

### Update Functions

| Function | Description |
|----------|-------------|
| `grest.active_stake_cache_update_check()` | Checks whether active stake cache needs update |
| `grest.active_stake_cache_update()` | Updates epoch active stake cache |
| `grest.asset_info_cache_update()` | Updates asset metadata cache |
| `grest.asset_registry_cache_update()` | Updates token registry cache |
| `grest.asset_txo_cache_update()` | Updates asset UTXO cache |
| `grest.epoch_info_cache_update()` | Updates epoch statistics cache |
| `grest.update_latest_epoch_info_cache()` | Updates latest epoch info cache |
| `grest.update_total_rewards_epoch_info_cache()` | Updates cached total rewards for an epoch |
| `grest.get_pool_history_data_bulk()` | Retrieves pool history rows for a range |
| `grest.pool_history_cache_update()` | Updates pool history (procedure) |
| `grest.update_pool_info_cache()` | Updates pool info cache (procedure) |
| `grest.pool_info_cache_update_check()` | Triggers pool info cache update when needed |
| `grest.pool_info_retire_status()` | Trigger function updating retire status on epoch change |
| `grest.update_stake_distribution_cache()` | Updates stake distribution (procedure) |
| `grest.stake_distribution_cache_update_check()` | Checks whether stake distribution cache needs update |

`grest.pool_offchain_metadata` and `grest.pool_offchain_fetch_error` are owned by the `grest_owner` role and populated by `koios-pool-meta-fetcher`, not by cron. A cron job (`pool-offchain-fetch-error-prune.sh`, default 30 days) prunes the error log.

---

## 01_blockchain

Basic blockchain information endpoints.

| Function | Description |
|----------|-------------|
| `grest.era_summaries()` | Get era summaries per CIP-0059 |
| `grest.genesis()` | Get blockchain genesis parameters |
| `grest.param_updates()` | Get protocol parameter updates |
| `grest.reserve_withdrawals()` | MIR withdrawals from reserves |
| `grest.tip()` | Get chain tip (latest block) |
| `grest.totals()` | Get circulating supply, treasury, rewards |
| `grest.treasury_withdrawals()` | MIR withdrawals from treasury |

---

## account

Stake account queries. These functions query by stake address (not payment address).

| Function | Description |
|----------|-------------|
| `grest.account_addresses()` | Get all payment addresses associated with stake address |
| `grest.account_assets()` | Get native asset holdings |
| `grest.account_direct_deposits()` | Get direct deposits into stake addresses (Dijkstra/CIP-159) |
| `grest.account_history()` | **[DEPRECATED]** Get active stake history |
| `grest.account_info()` | Get full account details (balance, delegation, rewards, direct deposits) |
| `grest.account_info_cached()` | Get account info from cache (faster) |
| `grest.account_list()` | List all stake addresses |
| `grest.account_reward_history()` | Get complete rewards history (incl. MIR) |
| `grest.account_rewards()` | **[DEPRECATED]** Get rewards history |
| `grest.account_stake_history()` | Get epoch-wise active stake |
| `grest.account_txs()` | Get transactions for stake address |
| `grest.account_update_history()` | Get registration/delegation/direct-deposit history |
| `grest.account_updates()` | **[DEPRECATED]** Get updates (registration, delegation, withdrawals) |
| `grest.account_utxos()` | Get UTXO set for stake address |

### Account Info Response Example

```json
{
  "stake_address": "stake1...",
  "status": "registered",
  "delegated_pool": "pool1...",
  "delegated_drep": "drep1...",
  "total_balance": 5000000,
  "withdrawable_balance": 1500000,
  "utxo": 3000000,
  "rewards": 1500000,
  "withdrawals": 0,
  "rewards_available": 1500000,
  "deposit": 2000000,
  "direct_deposit": 0,
  "reserves": 0,
  "treasury": 0,
  "proposal_refund": 0
}
```

Note: `rewards_available` is deprecated and currently mirrors `withdrawable_balance`.

---

## address

Payment address queries (not stake addresses).

| Function | Description |
|----------|-------------|
| `grest.address_assets()` | Get assets at address |
| `grest.address_info()` | Get address balance and UTXO set |
| `grest.address_list()` | List all used addresses |
| `grest.address_outputs()` | Get transaction outputs |
| `grest.address_txs()` | Get transactions for address |
| `grest.address_utxos()` | Get UTXO set for address |
| `grest.credential_txs()` | Get transactions by payment credential |
| `grest.credential_utxos()` | Get UTXOs by payment credential |

---

## assets

Native asset (NFT/FT) queries.

| Function | Description |
|----------|-------------|
| `grest.asset_addresses()` | Get addresses holding an asset |
| `grest.asset_history()` | Get mint/burn history |
| `grest.asset_info()` | Get asset metadata (supply, decimals, metadata); bulk and single-pair overloads in `asset_info_bulk.sql`/`asset_info_single.sql` |
| `grest.asset_list()` | List all native assets on chain |
| `grest.asset_nft_address()` | Get current owner of NFT |
| `grest.asset_summary()` | Get asset statistics (transactions, holders) |
| `grest.asset_token_registry()` | Get token registry metadata |
| `grest.asset_txs()` | Get transactions involving asset |
| `grest.asset_utxos()` | Get UTXOs containing asset |
| `grest.policy_asset_addresses()` | Get addresses for all assets in policy |
| `grest.policy_asset_info()` | Get info for all assets in policy |
| `grest.policy_asset_list()` | List all assets under a policy |
| `grest.policy_asset_mints()` | Get mint/burn details for policy |

### CIP-68 Support

The asset functions support CIP-68 token standard with CIP-67 label detection:
- **Label 100**: Reference/Metadata tokens
- **Label 222**: NFT
- **Label 333**: Fungible Token (FT)
- **Label 444**: Rich FT (RFT)
- **Label 500**: Royalty NFT

---

## blocks

Block information and queries.

| Function | Description |
|----------|-------------|
| `grest.block_info()` | Get detailed block information by hash |
| `grest.block_tx_cbor()` | Get raw transaction CBOR for blocks |
| `grest.block_tx_info()` | Get transaction details for blocks |
| `grest.block_txs()` | Get transaction hashes in blocks |
| `grest.blocks()` | List all blocks (paginated) |

### Block Info Response

```json
{
  "hash": "abc123...",
  "epoch_no": 400,
  "era": "Babbage",
  "abs_slot": 100000000,
  "epoch_slot": 43200,
  "block_height": 9000000,
  "block_size": 15000,
  "block_time": 1700000000,
  "tx_count": 50,
  "sub_tx_count": 0,
  "has_leios_cert": false,
  "vrf_key": "vrf_vk1...",
  "op_cert": "...",
  "op_cert_counter": 1,
  "pool": "pool1...",
  "proto_major": 8,
  "proto_minor": 0,
  "total_output": 5000000000,
  "total_fees": 2500000,
  "num_confirmations": 100,
  "parent_hash": "def456...",
  "child_hash": "ghi789..."
}
```

---

## epoch

Epoch-related queries.

| Function | Description |
|----------|-------------|
| `grest.epoch_block_protocols()` | Get block protocol distribution |
| `grest.epoch_info()` | Get epoch information and statistics (optional next-epoch stake) |
| `grest.epoch_params()` | Get epoch protocol parameters |
| `grest.epoch_summary_corrections_update()` | Internal: Fix epoch data inconsistencies |

---

## governance

Governance queries for Cardano Conway era (CIP-1694).

| Function | Description |
|----------|-------------|
| `grest.committee_info()` | Get current committee members |
| `grest.committee_votes()` | Get committee votes |
| `grest.drep_delegators()` | Get DRep delegators |
| `grest.drep_epoch_summary()` | Get DRep epoch summary |
| `grest.drep_info()` | Get DRep information |
| `grest.drep_list()` | List all registered DReps |
| `grest.drep_metadata()` | Get DRep metadata |
| `grest.drep_updates()` | Get DRep registration updates |
| `grest.drep_votes()` | Get DRep votes |
| `grest.drep_voting_power_history()` | Get DRep voting power history |
| `grest.drep_history()` | Alias for voting power history |
| `grest.pool_votes()` | Get SPO votes |
| `grest.pool_voting_power_history()` | Get SPO voting power |
| `grest.proposal_list()` | List all governance proposals |
| `grest.proposal_votes()` | Get votes on proposal |
| `grest.proposal_voting_summary()` | Get voting summary |
| `grest.vote_list()` | List all votes |
| `grest.voter_proposal_list()` | Get proposals voted by voter |

### Governance Response Types

**DRep Info:**
```json
{
  "drep_id": "drep1...",
  "hex": "...",
  "has_script": false,
  "drep_status": "registered",
  "deposit": 500000000,
  "active": true,
  "expires_epoch_no": 500,
  "amount": 1000000000,
  "meta_url": "https://...",
  "meta_hash": "...",
  "live_delegator_count": 10
}
```

**Proposal Types:**
- `InfoAction`
- `HardForkInitiation`
- `ParameterChange`
- `TreasuryWithdrawals`
- `NewCommittee`
- `NoConfidence`
- `NewConstitution`
- `Auto-abstain` DReps

---

## pool

Stake pool queries.

| Function | Description |
|----------|-------------|
| `grest.pool_blocks()` | Get blocks minted by pool |
| `grest.pool_bls_coverage()` | Get the share of active stake held by pools with a BLS key (Leios) |
| `grest.pool_calidus_keys()` | List valid Calidus keys |
| `grest.pool_delegators()` | Get current delegators |
| `grest.pool_delegators_list()` | Get delegator list (brief) |
| `grest.pool_delegators_history()` | Get delegator history |
| `grest.pool_groups()` | Get pool group assignments |
| `grest.pool_history()` | Get pool performance history |
| `grest.pool_info()` | Get pool details |
| `grest.pool_invalid_delegators()` | Get invalid delegators for epoch |
| `grest.pool_list()` | List all pools |
| `grest.pool_metadata()` | Get pool metadata |
| `grest.pool_owner_history()` | Get owner pledge history |
| `grest.pool_registrations()` | Get pool registrations |
| `grest.pool_relays()` | Get pool relay info |
| `grest.pool_retirements()` | Get pool retirements |
| `grest.pool_stake_snapshot()` | Get stake snapshots (Mark/Set/Go) |
| `grest.pool_updates()` | Get pool updates |

`pool_info`, `pool_list`, `pool_metadata` and `pool_updates` read `meta_json` (and `pool_list` ticker) from `grest.pool_offchain_metadata`; `pool_updates` only shows cached metadata for the update matching `last_pool_update_id`.

### Pool Status Values

- `registered`: Pool is active
- `retiring`: Pool announced retirement
- `retired`: Pool fully retired

---

## script

Smart contract script queries.

| Function | Description |
|----------|-------------|
| `grest.datum_info()` | Get datum information |
| `grest.native_script_list()` | List native (timelock/multisig) scripts |
| `grest.plutus_script_list()` | List Plutus scripts |
| `grest.reference_script_utxos()` | Get reference script UTXOs |
| `grest.script_info()` | Get script details |
| `grest.script_redeemers()` | Get script redeemers |
| `grest.script_utxos()` | Get UTXOs at script addresses |

---

## transactions

Transaction queries.

| Function | Description |
|----------|-------------|
| `grest.tx_by_metalabel()` | Get txs by metadata label |
| `grest.tx_cbor()` | Get raw transaction CBOR |
| `grest.tx_info()` | Get transaction details |
| `grest.tx_metadata()` | Get transaction metadata |
| `grest.tx_metalabels()` | List all metadata labels |
| `grest.tx_outs_epoch()` | Get outputs for epoch |
| `grest.tx_status()` | Get transaction confirmations |
| `grest.tx_treasury_donations_epoch()` | Get treasury donations |
| `grest.tx_utxos()` | Get transaction inputs/outputs |
| `grest.utxo_info()` | Get UTXO details |

### Transaction Info Options

The `tx_info()` function accepts optional boolean parameters:
- `_inputs`: Include transaction inputs
- `_metadata`: Include metadata
- `_assets`: Include minted/burned assets
- `_withdrawals`: Include withdrawals
- `_certs`: Include certificates
- `_scripts`: Include scripts
- `_bytecode`: Include Plutus bytecode
- `_governance`: Include governance votes

`tx_info()` reads what a transaction states (outputs, inputs, assets, withdrawals, metadata, certificates, votes, native scripts) from its stored bytes in `tx_cbor`, with the transaction decoder of pg_cardano 1.3.0 or newer (`cardano.tx_decode`, `cardano.tx_output`). The rest comes from db-sync's tables, also the Dijkstra lists (`direct_deposits`, `account_balance_intervals`, `guards`, `required_guards`) and the links of a batch (`parent_tx_hash`, `sub_tx_hashes`). A sub-transaction is decoded from its own row in `tx_cbor`. db-sync has to run with `tx_cbor` enabled for the whole chain; only the entries of the genesis block have no bytes.

The decoder reads 1,024 levels of nesting. Below that depth a value is returned as CBOR: `{"cbor": "<hex>"}` in metadata, `{"type": "cbor", "cbor": "<hex>"}` in a native script. This is kept on purpose, also where db-sync's tables hold the full JSON (`script.json`), so that the depth of an answer is bounded.

`tx_info()` is created with `SET plan_cache_mode = force_generic_plan`, so a connection plans its statements once. Without it PostgreSQL plans them again on every call, which for a call of one or a few transactions takes longer than running them.

Note: Most list/array RPCs across account, address, blocks, governance, pool, script and transactions also have single-value overloads (used by GET paths) in addition to the bulk array signatures.

---

## db-scripts

Database initialization and management scripts (`files/grest/rpc/db-scripts/basics.sql`, `reset_grest.sql`).

### Key Setup Objects

```sql
-- Schemas
CREATE SCHEMA grest;
CREATE SCHEMA grestv0;

-- Roles
CREATE ROLE web_anon NOLOGIN;
CREATE ROLE authenticator LOGIN;
CREATE ROLE grest_owner NOLOGIN; -- writes grest-owned tables (pool meta fetcher)

-- Schema privileges and search path
GRANT USAGE ON SCHEMA grest, grestv0, public, cardano TO authenticator, web_anon;
GRANT SELECT ON ALL TABLES IN SCHEMA grest TO authenticator, web_anon;
GRANT USAGE ON SCHEMA grest TO grest_owner;
ALTER ROLE web_anon SET search_path TO grest, public;
ALTER ROLE authenticator SET search_path TO grest, public;

-- Control table (tracks cache state)
CREATE TABLE grest.control_table (
  key text PRIMARY KEY,
  last_value text NOT NULL,
  artifacts text
);

-- Genesis parameters
CREATE TABLE grest.genesis (
  networkmagic,
  networkid,
  activeslotcoeff,
  ...
  dijkstragenesis
);

-- Era mapping (CIP-0059)
CREATE TABLE grest.era_map (
  phase, era, protocol_major, protocol_minor,
  ledger_protocol, consensus_mechanism, notes
);

-- Pool groups (populated by cron)
CREATE TABLE grest.pool_groups (
  pool_id_bech32 text PRIMARY KEY,
  pool_group text,
  ticker text,
  adastat_group text,
  balanceanalytics_group text
);
```

The script also drops/recreates existing `grest` functions and `grest.%` triggers on `public`, sets `statement_timeout = 125000` and `jit = off` for `authenticator`, and defines helper functions `get_query_pids_partial_match`, `kill_queries_partial_match` and `update_control_table`.

---

## 02_indexes

Additional database indexes for query optimization beyond vanilla db-sync.

```sql
-- Unique constraints / indexes (13_1.sql)
CREATE UNIQUE INDEX unique_ada_pots ON public.ada_pots USING btree (block_id);
CREATE UNIQUE INDEX unique_delegation ON public.delegation USING btree (tx_id, cert_index);
CREATE UNIQUE INDEX unique_ma_tx_mint ON public.ma_tx_mint USING btree (ident, tx_id);
CREATE UNIQUE INDEX unique_pool_update ON public.pool_update USING btree (registered_tx_id, cert_index);
-- ... and more

-- Performance indexes (13_3/13_5/13_6/13_7/dijkstra.sql)
CREATE INDEX idx_ma_tx_out_ident ON ma_tx_out (ident) INCLUDE (tx_out_id, quantity);
CREATE INDEX idx_address_address ON address USING hash (address);
CREATE INDEX idx_voting_procedure_tx_id ON voting_procedure (tx_id DESC);
CREATE INDEX idx_tx_parent_tx_id ON public.tx USING btree (parent_tx_id) WHERE parent_tx_id IS NOT NULL;
```

---

## Cron Jobs (`files/grest/cron/jobs/`)

The cron scripts call cache/update functions after checking DB freshness (usually skipping if no new block in 300s):

- `active-stake-cache-update.sh`
- `asset-info-cache-update.sh`
- `asset-registry-update.sh` (clones/updates cardano-token-registry, loads CSV)
- `asset-txo-cache-update.sh`
- `cli-protocol-params-update.sh` (queries cardano-cli and stores JSON in `control_table`)
- `epoch-info-cache-update.sh`
- `epoch-summary-corrections-update.sh`
- `pool-groups-update.sh`
- `pool-history-cache-update.sh`
- `pool-info-cache-update.sh`
- `pool-offchain-fetch-error-prune.sh` (deletes `grest.pool_offchain_fetch_error` rows older than N days, default 30)
- `populate-next-epoch-nonce.sh`
- `stake-distribution-update.sh`

## Cache Update Workflow

Most cached tables use a cron-based approach to stay updated:

```text
1. Check if update is needed (epoch/block height difference)
2. Acquire advisory lock (prevent concurrent updates)
3. Update cache table
4. Update control_table with last processed position
5. Release lock
```

Key `grest.control_table` keys include:
- `last_active_stake_validated_epoch`
- `asset_info_cache_last_tx_id`
- `asset_registry_commit`
- `cli_protocol_params`
- `epoch_info_cache_last_updated`
- `last_epoch_summary_data_checked`
- `pool_groups_check`
- `pool_history_cache_last_updated`
- `pool_info_cache_last_block_height`
- `stake_distribution_lbh`

`grest.pool_offchain_metadata` is updated asynchronously by `koios-pool-meta-fetcher` (not by DB cron); see `files/grest/pool-meta-fetcher/README.md` and `openspec/`.

---

## Pool Metadata Fetcher

`files/grest/pool-meta-fetcher/` is a Go daemon (`koios-pool-meta-fetcher`) that fetches each pool's most recent `pool_update` metadata URL, validates size/content-type/JSON/hash and upserts `grest.pool_offchain_metadata`. Failures are logged to `grest.pool_offchain_fetch_error`, with exponential retry via `consecutive_failures`/`next_attempt_at` on the live row. It is configured by YAML (`database_url`, `network_name`, `schema_name`, `fetch.*`, `database.*`, `health.*`, `logging.*`; see `openspec/specs/pool-meta-fetcher-config/spec.md`) and exposes `/healthz`, `/readyz` and optional `/debug/pools`.

Operators must disable db-sync's own fetcher (`insert_options.offchain_pool_data: disable`). The embed migrations are mirrored by `files/grest/rpc/00_cached_tables/pool_offchain_metadata.sql` and `pool_offchain_fetch_error.sql`.

---

## Access Control

```sql
-- web_anon has SELECT on grest schema
GRANT USAGE ON SCHEMA grest TO web_anon;
GRANT SELECT ON ALL TABLES IN SCHEMA grest TO web_anon;

-- grest_owner owns daemon-populated tables and can write them
GRANT USAGE ON SCHEMA grest TO grest_owner;
GRANT SELECT ON grest.pool_offchain_metadata TO web_anon;
GRANT INSERT, UPDATE, DELETE ON grest.pool_offchain_metadata TO grest_owner;
GRANT USAGE ON SEQUENCE grest.pool_offchain_metadata_id_seq TO grest_owner;

-- PostgREST configuration
-- authenticator role handles authentication
-- web_anon role is the default role for unauthenticated requests
```

---

## Usage via PostgREST

Once deployed, access functions like:

```bash
# Get account info
curl "https://api.koios.rest/api/v1/account_info?_stake_addresses=[\"stake1...\"]"

# Get pool info
curl "https://api.koios.rest/api/v1/pool_info?_pool_bech32_ids=[\"pool1...\"]"

# Get asset info
curl "https://api.koios.rest/api/v1/asset_info?_asset_policy=abc...&_asset_name=MYTOKEN"
```

---

## Performance Notes

- Most cached tables are updated asynchronously via cron jobs; `grest.pool_offchain_metadata` is updated by `koios-pool-meta-fetcher`.
- Some functions have both cached and non-cached versions.
- Account info uses `stake_distribution_cache` for speed.
- Asset queries use `asset_info_cache` and `asset_tx_out_cache`.
- Pool history uses `pool_history_cache` for historical data.
- Pool current metadata uses `pool_offchain_metadata`, joined by `pool_info`, `pool_list`, `pool_metadata` and `pool_updates`.
