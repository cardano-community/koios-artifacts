#!/bin/bash
DB_NAME=cexplorer
NWMAGIC=
EPOCH_LENGTH=
PROM_URL=
CCLI=
export CARDANO_NODE_SOCKET_PATH=

echo "$(date +%F_%H:%M:%S) Running next epoch nonce calculation..."

# TODO possibly initialize EPOCH_LENGTH from database as well
PROTO_MAJ=$(psql ${DB_NAME} -c "select protocol_major from epoch_param where epoch_no = (select max(epoch_no) from public.epoch_param);" -t)
SECURITY_PARAM=$(psql ${DB_NAME} -c "select securityparam from grest.genesis;" -t)
ACTIVE_SLOT_COEFF=$(psql ${DB_NAME} -c "select activeslotcoeff from grest.genesis;" -t)
WINDOW_SIZE=2
if [[ $PROTO_MAJ -gt 8 ]]; then
  WINDOW_SIZE=3
fi
#echo "from db: security_param ${SECURITY_PARAM}, active slot coeff ${ACTIVE_SLOT_COEFF}, window size $WINDOW_SIZE based on protocol major $PROTO_MAJ"

min_slot=$(echo "${EPOCH_LENGTH} - (${WINDOW_SIZE} * (${SECURITY_PARAM} / ${ACTIVE_SLOT_COEFF}))" | bc)
if [[ -z $min_slot ]]; then
  min_slot=$((EPOCH_LENGTH * 7 / 10))
  echo "WARNING: Falling back to percent-based calculation, initialized min_slot to ${min_slot}"
fi
#echo "Initialized min_slot to $min_slot"

read -r current_epoch current_slot_in_epoch <<< "$(
  curl -s "${PROM_URL}" | awk '
    $1=="cardano_node_metrics_epoch_int"        { epoch=$2 }
    $1=="cardano_node_metrics_slotInEpoch_int"  { slot=$2 }
    END { print epoch, slot }
  '
)"
if [[ ! "${current_epoch}" =~ ^[0-9]+$ || ! "${current_slot_in_epoch}" =~ ^[0-9]+$ ]]; then
  echo "$(date +%F_%H:%M:%S) ERROR: Unable to read epoch/slot metrics from ${PROM_URL}" >&2
  exit 1
fi

next_epoch=$((current_epoch + 1))

if [[ ${current_slot_in_epoch} -ge ${min_slot} ]]; then
  if ! protocol_state="$(${CCLI} query protocol-state --testnet-magic "${NWMAGIC}" 2>/dev/null)"; then
    echo "$(date +%F_%H:%M:%S) ERROR: cardano-cli query protocol-state failed" >&2
    exit 1
  fi
  candidate_nonce=$(printf '%s' "${protocol_state}" | jq -r '.candidateNonce // empty')
  last_block_nonce=$(printf '%s' "${protocol_state}" | jq -r '.lastEpochBlockNonce // empty')
  if [[ ! "${candidate_nonce}" =~ ^[0-9a-fA-F]+$ || ! "${last_block_nonce}" =~ ^[0-9a-fA-F]+$ ]]; then
    echo "$(date +%F_%H:%M:%S) ERROR: protocol-state is missing candidateNonce or lastEpochBlockNonce" >&2
    exit 1
  fi
  next_epoch_nonce=$(printf '%s%s' "${candidate_nonce}" "${last_block_nonce}" | xxd -r -p | b2sum -b -l 256 | awk '{print $1}')
  psql ${DB_NAME} -qbt -c "INSERT INTO grest.epoch_info_cache (epoch_no, p_nonce) VALUES (${next_epoch}, '${next_epoch_nonce}') ON CONFLICT(epoch_no) DO UPDATE SET p_nonce='${next_epoch_nonce}';"
fi

echo "$(date +%F_%H:%M:%S) Job done!"
