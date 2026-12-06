#!/usr/bin/env bash
# End-to-end demo / self-test of the retrieval API against a running service.
#
# Assumes the service runs with the compose defaults:
#   WORK_QUOTA_BYTES=16777216 (16 MiB), CHUNK_SIZE_BYTES=262144,
#   RESTORE_CHUNK_DELAY_MS=100, DOWNLOAD_CHUNK_DELAY_MS=200
# and that ./data was seeded by scripts/seed_cold.sh.
#
# Usage:  ./scripts/demo.sh
# Overrides: BASE_URL, COLD_DIR_HOST, WORK_DIR_HOST
set -uo pipefail
cd "$(dirname "$0")/.."

BASE_URL=${BASE_URL:-http://127.0.0.1:8000}
COLD_DIR_HOST=${COLD_DIR_HOST:-./data/cold}
WORK_DIR_HOST=${WORK_DIR_HOST:-./data/work}

MIB=1048576
SIZE_4M=$((4 * MIB))     # SPEC-0001..0004
SIZE_FLAKY=$MIB          # SPEC-FLAKY
QUOTA=$((16 * MIB))

PASS=0; FAIL=0
ok()   { echo "  PASS  $1"; PASS=$((PASS + 1)); }
bad()  { echo "  FAIL  $1"; FAIL=$((FAIL + 1)); }
check(){ if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (expected=$2 got=$3)"; fi; }

req() { # <method> <path> [json-body]  -> globals CODE, BODY
  local tmp; tmp=$(mktemp)
  if [ $# -ge 3 ]; then
    CODE=$(curl -sS -o "$tmp" -w "%{http_code}" -X "$1" "$BASE_URL$2" \
             -H 'Content-Type: application/json' -d "$3")
  else
    CODE=$(curl -sS -o "$tmp" -w "%{http_code}" -X "$1" "$BASE_URL$2")
  fi
  BODY=$(cat "$tmp"); rm -f "$tmp"
}

post_retrieval() { # <archive_id> <ttl_seconds> -> stdout: response body
  curl -sS -X POST "$BASE_URL/retrievals" -H 'Content-Type: application/json' \
       -d "{\"archive_id\":\"$1\",\"ttl_seconds\":$2}"
}

wait_state() { # <ticket_id> <desired copy_state>
  local tid=$1 want=$2 i s=""
  for i in $(seq 1 90); do
    req GET "/retrievals/$tid"
    s=$(echo "$BODY" | jq -r .copy_state)
    [ "$s" = "$want" ] && return 0
    sleep 0.5
  done
  echo "    (timeout waiting for $tid to reach '$want', last='$s')" >&2
  return 1
}

download_and_verify() { # <ticket_id> <archive_id>
  local tid=$1 aid=$2 out a b
  out=$(mktemp)
  CODE=$(curl -sS -o "$out" -w "%{http_code}" "$BASE_URL/retrievals/$tid/download")
  if [ "$CODE" != 200 ]; then rm -f "$out"; echo "http-$CODE"; return 1; fi
  a=$(sha256sum "$out" | cut -d' ' -f1)
  b=$(sha256sum "$COLD_DIR_HOST/$aid" | cut -d' ' -f1)
  rm -f "$out"
  [ "$a" = "$b" ] && echo "ok" || { echo "sha-mismatch"; return 1; }
}

stats_work_used() { req GET /stats; echo "$BODY" | jq -r .work.used_bytes; }
stats_cold_read() { req GET /stats; echo "$BODY" | jq -r .cold.bytes_read_total; }

echo "=================================================================="
echo "Demo against $BASE_URL"
echo "=================================================================="
req GET /healthz || true
check "service healthy" 200 "$CODE"

# ------------------------------------------------------------------
echo
echo "[A] Concurrent retrievals of one archive share a single restore"
# ------------------------------------------------------------------
cold0=$(stats_cold_read)
tmpd=$(mktemp -d)
post_retrieval SPEC-0001 600 > "$tmpd/r1.json" &
post_retrieval SPEC-0001 600 > "$tmpd/r2.json" &
post_retrieval SPEC-0001 600 > "$tmpd/r3.json" &
wait
t1=$(jq -r .ticket_id "$tmpd/r1.json")
t2=$(jq -r .ticket_id "$tmpd/r2.json")
t3=$(jq -r .ticket_id "$tmpd/r3.json")
shared_true=$(jq -r .restore_shared "$tmpd/r1.json" "$tmpd/r2.json" "$tmpd/r3.json" | grep -c true || true)
check "3 concurrent tickets issued" 3 "$(echo "$t1 $t2 $t3" | wc -w)"
check "exactly 2 of 3 attached to the shared in-flight restore" 2 "$shared_true"

req GET "/retrievals/$t1/download"
check "download refused while copy is still being written (409)" 409 "$CODE"

wait_state "$t1" ready && ok "shared restore finished"
cold1=$(stats_cold_read)
check "cold volume read exactly once for 3 tickets (4 MiB)" $SIZE_4M $((cold1 - cold0))
check "work usage is one copy (4 MiB)" $SIZE_4M "$(stats_work_used)"
for t in $t1 $t2 $t3; do
  check "ticket ${t:0:8} downloads with matching sha256" ok "$(download_and_verify "$t" SPEC-0001)"
done

# ------------------------------------------------------------------
echo
echo "[B] Expired ticket: in-flight download finishes, new download refused"
# ------------------------------------------------------------------
cold0=$(stats_cold_read)
req POST /retrievals '{"archive_id":"SPEC-0001","ttl_seconds":2}'
texp=$(echo "$BODY" | jq -r .ticket_id)
check "ready copy reused instantly (no new restore)" ready "$(echo "$BODY" | jq -r .copy_state)"
check "reuse caused zero cold reads" 0 "$(($(stats_cold_read) - cold0))"

out=$(mktemp)
curl -sS -o "$out" "$BASE_URL/retrievals/$texp/download" &   # 4 MiB at 200ms/256KiB ~= 3.2s, deadline at 2s
dlpid=$!
sleep 3   # deadline passes mid-download
wait $dlpid
a=$(sha256sum "$out" | cut -d' ' -f1); b=$(sha256sum "$COLD_DIR_HOST/SPEC-0001" | cut -d' ' -f1); rm -f "$out"
check "download started before deadline ran to completion intact" "$a" "$b"
req GET "/retrievals/$texp/download"
check "same ticket refused after deadline (403)" 403 "$CODE"

# ------------------------------------------------------------------
echo
echo "[C] Failed copy cleans up and can be retried"
# ------------------------------------------------------------------
used0=$(stats_work_used)
chmod 000 "$COLD_DIR_HOST/SPEC-FLAKY"   # cold file unreadable -> copy fails
req POST /retrievals '{"archive_id":"SPEC-FLAKY","ttl_seconds":600}'
tfail=$(echo "$BODY" | jq -r .ticket_id)
check "ticket issued for flaky archive" 201 "$CODE"
wait_state "$tfail" failed && ok "restore reported as failed"
check "quota reservation released after failure" "$used0" "$(stats_work_used)"
leftovers=$(ls "$WORK_DIR_HOST" | grep -c '\.part$' || true)
check "no .part leftovers on work volume" 0 "$leftovers"
req GET "/retrievals/$tfail/download"
check "failed copy not downloadable (409)" 409 "$CODE"

chmod 444 "$COLD_DIR_HOST/SPEC-FLAKY"   # repair cold file -> retry allowed
req POST /retrievals '{"archive_id":"SPEC-FLAKY","ttl_seconds":600}'
tok=$(echo "$BODY" | jq -r .ticket_id)
check "retry accepted after failure" 201 "$CODE"
wait_state "$tok" ready && ok "retry restored the archive"
check "retried copy downloads with matching sha256" ok "$(download_and_verify "$tok" SPEC-FLAKY)"

# ------------------------------------------------------------------
echo
echo "[D] Quota: recycle eligible copies, else report missing bytes"
# ------------------------------------------------------------------
req POST /retrievals '{"archive_id":"SPEC-0002","ttl_seconds":600}'
t_0002=$(echo "$BODY" | jq -r .ticket_id); wait_state "$t_0002" ready
req POST /retrievals '{"archive_id":"SPEC-0003","ttl_seconds":25}'   # short TTL -> soon recyclable
t_0003=$(echo "$BODY" | jq -r .ticket_id); wait_state "$t_0003" ready
used_now=$(stats_work_used)   # 4 (0001) + 1 (FLAKY) + 4 (0002) + 4 (0003) = 13 MiB
check "work usage 13 MiB before admission test" $((13 * MIB)) "$used_now"

req POST /retrievals '{"archive_id":"SPEC-0004","ttl_seconds":600}'
check "SPEC-0004 refused with 507 (all copies pinned by live tickets)" 507 "$CODE"
check "507 reports the missing bytes (1 MiB)" $MIB "$(echo "$BODY" | jq -r .detail.missing_bytes)"

echo "    waiting 26s for SPEC-0003's ticket to expire..."
sleep 26
req POST /retrievals '{"archive_id":"SPEC-0004","ttl_seconds":600}'
t_0004=$(echo "$BODY" | jq -r .ticket_id)
check "SPEC-0004 admitted after SPEC-0003 became recyclable" 201 "$CODE"
wait_state "$t_0004" ready && ok "SPEC-0004 restored into reclaimed space"
req GET /stats
gone=$(echo "$BODY" | jq -r '[.work.copies[].archive_id] | index("SPEC-0003") // "recycled"')
check "SPEC-0003 copy was recycled on demand" recycled "$gone"
check "work usage back to 13 MiB" $((13 * MIB)) "$(echo "$BODY" | jq -r .work.used_bytes)"

req POST /retrievals '{"archive_id":"SPEC-HUGE","ttl_seconds":600}'
check "SPEC-HUGE (24 MiB > quota) refused with 507" 507 "$CODE"
check "507 reports full shortfall (21 MiB)" $((21 * MIB)) "$(echo "$BODY" | jq -r .detail.missing_bytes)"

# ------------------------------------------------------------------
echo
echo "[E] Final stats"
# ------------------------------------------------------------------
req GET /stats
echo "$BODY" | jq '{work: {used_bytes: .work.used_bytes, quota_bytes: .work.quota_bytes, copies: [.work.copies[] | {archive_id, state, size_bytes, active_downloads}]}, cold: .cold}'
rm -rf "$tmpd"

echo
echo "=================================================================="
echo "RESULT: $PASS passed, $FAIL failed"
echo "=================================================================="
[ "$FAIL" -eq 0 ]
