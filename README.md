# Koios Artifacts Repository

Various Artifacts related to [Koios project](https://www.koios.rest) management and assets that are used for website - look at repository map below for further info.
Provisioning scripts to run an instance are part of [guild-operators repo](https://cardano-community.github.io/guild-operators/Build/grest/) alongwith Koios SPO tools

## Repository Map

```
.
├── .github/workflows/       # CI for pool meta fetcher, binaries and Preview API tests
├── api-tests/               # Deterministic post-deployment Preview API test runner
├── files/
│   └── grest/
│       ├── cron/jobs/       # Cron jobs for cache, registry, protocol-parameter and prune updates
│       ├── pool-meta-fetcher/ # Go daemon that fetches and validates off-chain pool metadata
│       ├── rpc/             # PostgreSQL RPC functions, cached tables, indexes, db-scripts
│       └── utils/           # Frontend utility JS snippets
├── html/                    # HTML page used for https://api.koios.rest website
├── images/                  # Images used for website (incl. projects building on Koios)
├── openspec/                # Capability specs, design notes and task tracking
├── specs/                   # OpenAPI fragments, fixtures, generator and generated results/
├── tests/                   # Pytest/PostgREST endpoint tests and Schemathesis helpers
├── topology/                # Topology files of public Koios nodes
│   ├── topology-mainnet.json
│   ├── topology-preprod.json
│   └── topology-preview.json
├── AGENT.md                 # Detailed repository and RPC function reference
├── LICENSE                  # License for use of artifacts within this repository
├── Makefile                 # SQL lint/format targets (sqlfluff)
├── README.md                # This file
└── projects.json            # List of projects (in JSON format) that are using Koios
```

## API Specs

The specs can be browsed for each network using below:

| Network | Link                       |
|:--------|:--------------------------:|
| Mainnet | https://api.koios.rest     |
| PreProd | https://preprod.koios.rest |
| Preview | https://preview.koios.rest |

Generated OpenAPI specs live in `specs/results/` (`koiosapi-mainnet.yaml`, `koiosapi-preprod.yaml`, `koiosapi-preview.yaml`) together with `gresturlmap`. Regenerate them from the fragments and fixtures with `python3 specs/createspecs.py`; see `specs/README.md` for the edit workflow and `--check` verification.

## Pool Metadata Fetcher

`files/grest/pool-meta-fetcher/` contains the Go daemon `koios-pool-meta-fetcher` that replaces db-sync's Haskell off-chain pool metadata fetcher. It validates and stores the current off-chain metadata in `grest.pool_offchain_metadata` (with failures in `grest.pool_offchain_fetch_error`), and the pool RPCs (`pool_info`, `pool_list`, `pool_metadata`, `pool_updates`) read from it.

See `files/grest/pool-meta-fetcher/README.md` and `openspec/` for configuration, deployment and design details. Operators should set `insert_options.offchain_pool_data: disable` in the `cardano-db-sync` configuration; upstream defaults to disabled since 13.7.0.1.

## Testing and Linting

- `api-tests/` is the deterministic Preview API post-deployment runner (`python api-tests/run.py ...`), driven by `.github/workflows/preview-api-tests.yml`. See `api-tests/README.md`.
- `tests/` contains endpoint-level pytest/PostgREST tests and Schemathesis helpers; see `tests/setup-tests.sh` and `tests/TESTING_DESIGN.md`.
- The pool meta fetcher has its own unit/integration tests (`cd files/grest/pool-meta-fetcher && make test`).
- SQL formatting/linting uses sqlfluff via the root `Makefile` (`make lint`, `make fix`).

## Project Management

Koios team operates gRest layer in a transparent manner and progress/millestones can be accessed at any time (accessible [here](https://github.com/orgs/cardano-community/projects/1/views/2))

## Further discussions

You can connect and discuss with Koios teams on [Telegram](https://t.me/CardanoKoios/1), [Discord](https://discord.gg/zSrC9WZbNN) or feel free to contribute to any of the repositories.
