#!/bin/bash
DB_NAME=cexplorer
RETENTION_DAYS=${1:-30}

psql ${DB_NAME} -qbt -c "DELETE FROM grest.pool_offchain_fetch_error WHERE attempted_at < now() - interval '${RETENTION_DAYS} days';" 1>/dev/null
