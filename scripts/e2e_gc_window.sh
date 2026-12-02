#!/usr/bin/env bash
# GC-window test: for large databases, create the changefeeds at T0 *before* the snapshot, so the
# EXPORT AS OF SYSTEM TIME T0 can run longer than gc.ttlseconds. Runs on the local docker stack only
# (CockroachDB container + Spanner emulator); it shortens gc.ttlseconds on its own test database
# and changefeed.protect_timestamp_interval on the test cluster (restored at the end).
#
#   ./scripts/e2e_gc_window.sh          # ~5 min;  TTL=60 by default
#
# Steps
#   2  control:   EXPORT AS OF a timestamp older than gc.ttlseconds, no changefeed  -> expected to fail
#   3  probe A:   changefeed created at T0 and left RUNNING; after the TTL, EXPORT AS OF T0
#                 (a running changefeed moves its protected timestamp forward with its high-water mark)
#   4  procedure: changefeeds created at T0 and PAUSED; after the TTL, snapshot --t0 T0, load,
#                 validate at T0; then RESUME, replicate, validate the changes made after T0
# Results: .local/e2e/gcwindow-results.txt   Log: .local/e2e/gcwindow.log
set -uo pipefail
cd "$(dirname "$0")/.."
if ! command -v crdb2spanner >/dev/null 2>&1; then
  if [ -f .venv/bin/activate ]; then . .venv/bin/activate; fi
  command -v crdb2spanner >/dev/null 2>&1 || { echo "crdb2spanner not found: pip install -e . (in .venv)"; exit 1; }
fi

CFG=tests/e2e/job.gcwindow.yaml
TTL=${TTL:-60}
WAIT=$((TTL + 45))
OUT=.local/e2e
mkdir -p "$OUT" .local/extern
exec > >(tee "$OUT/gcwindow.log") 2>&1

RESULTS=(); FAILS=0
step()  { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
record(){ RESULTS+=("$1  $2"); [ "$1" = "FAIL" ] && FAILS=$((FAILS + 1)); printf '\033[1m[%s]\033[0m %s\n' "$1" "$2"; }
check() { local name=$1; shift; if "$@"; then record PASS "$name"; else record FAIL "$name"; fi; }
summary() {
  step "Summary"
  printf '%s\n' "${RESULTS[@]}" | tee "$OUT/gcwindow-results.txt"
  echo "failures: $FAILS" | tee -a "$OUT/gcwindow-results.txt"
}
c2s()     { crdb2spanner "$@"; }
crdb()    { docker compose exec -T cockroach ./cockroach sql --insecure "$@"; }
crdb_q()  { crdb -d gcwin --format=csv -e "$1" | tail -n +2; }
in_crdb() { docker compose exec -T cockroach sh -c "$1"; }
hlc()     { crdb_q "SELECT cluster_logical_timestamp()::STRING"; }
share_extern() { in_crdb "chmod -R a+rX /cockroach/cockroach-data/extern 2>/dev/null || true"; }
feeds()   { echo "SELECT job_id FROM [SHOW CHANGEFEED JOBS] WHERE description LIKE '%gcwin/$1%' AND status IN ('running','paused')"; }
restore() { [ -n "${ORIG_PTS:-}" ] && crdb -e "SET CLUSTER SETTING changefeed.protect_timestamp_interval = '$ORIG_PTS'" >/dev/null 2>&1; }
must()    { "$@" || { record FAIL "SETUP: $*"; restore; summary; exit 1; }; }
trap restore EXIT

force_gc() {  # ask CockroachDB to run MVCC GC on the test ranges now (best effort)
  crdb -d gcwin -e "SELECT crdb_internal.kv_enqueue_replica(range_id, 'mvccGC', true)
                    FROM [SHOW RANGES FROM DATABASE gcwin]" >/dev/null 2>&1 ||
    echo "  (could not force GC; relying on CockroachDB's strict GC TTL enforcement)"
}
show_pts() {
  echo "  protected timestamps (ts <= T0 means T0 is still protected):"
  crdb --format=table -e "SELECT id, ts, meta_type, num_spans FROM system.protected_ts_records ORDER BY ts" 2>&1 | sed 's/^/    /' || true
}
export_at() {  # $1 = HLC, $2 = output folder name; prints the error, returns its status
  crdb -d gcwin -e "EXPORT INTO PARQUET 'nodelocal://1/gcwin/$2' FROM SELECT * FROM gc_items AS OF SYSTEM TIME '$1'" \
    > "$OUT/gcwindow_export_$2.log" 2>&1
  local rc=$?; [ $rc -ne 0 ] && grep -iE "error|threshold" "$OUT/gcwindow_export_$2.log" | head -3; return $rc
}
BATCH=0
changes() {   # some DML after T0, for CDC to carry; $1 = label, $2 = 0..9 (which rows to touch)
  BATCH=$((BATCH + 1))
  crdb -d gcwin -e "UPDATE gc_items SET n = n + 1, v = 'upd-$1' WHERE id % 10 = $2;
                    DELETE FROM gc_items WHERE id % 97 = $2;
                    INSERT INTO gc_items (id, v, n) SELECT g, 'new-$1', 0 FROM generate_series(100000 + $BATCH * 100, 100000 + $BATCH * 100 + 49) g;
                    INSERT INTO gc_log (msg, n) SELECT 'log-$1', g FROM generate_series(1, 20) g;" >/dev/null
}
wait_flush() {
  local t=$1 behind
  for _ in $(seq 1 90); do
    behind=$(crdb_q "SELECT count(*) FROM [SHOW CHANGEFEED JOBS] WHERE status = 'running'
             AND description LIKE '%gcwin/cdc/%' AND (high_water_timestamp IS NULL OR high_water_timestamp < ${t})")
    [ "$behind" = "0" ] && return 0
    sleep 2
  done
  echo "changefeeds did not reach $t"; return 1
}

# ------------------------------------------------------------------------------------
step "0. Reset (test database gcwin only)"
must docker compose up -d cockroach spanner-emulator crdb-init
until [ "$(docker compose ps -a --format '{{.Service}} {{.State}}' | awk '$1=="crdb-init"{print $2}')" = "exited" ]; do sleep 2; done
crdb -e "CANCEL JOBS ($(feeds ""))" >/dev/null 2>&1 || true
in_crdb "rm -rf /cockroach/cockroach-data/extern/gcwin" || true
rm -rf .local/jobs/gcwindow .local/dlq/gcwindow
SPANNER_EMULATOR_HOST=localhost:9010 python3 -c '
from google.cloud import spanner
db = spanner.Client(project="local-project").instance("local-instance").database("gcwin")
try:
    if db.exists(): db.drop()
except Exception: pass
' || true
ORIG_PTS=$(crdb --format=csv -e "SHOW CLUSTER SETTING changefeed.protect_timestamp_interval" | tail -1)
echo "  changefeed.protect_timestamp_interval was $ORIG_PTS -> 10s for this test"
must crdb -e "SET CLUSTER SETTING changefeed.protect_timestamp_interval = '10s'"
crdb -e "SET CLUSTER SETTING kv.rangefeed.enabled = true" >/dev/null
echo "  kv.gc_ttl.strict_enforcement.enabled = $(crdb --format=csv -e 'SHOW CLUSTER SETTING kv.gc_ttl.strict_enforcement.enabled' | tail -1)"

step "1. Test database with gc.ttlseconds = $TTL"
must crdb -e "DROP DATABASE IF EXISTS gcwin CASCADE; CREATE DATABASE gcwin;
  CREATE TABLE gcwin.gc_items (id INT8 PRIMARY KEY, v STRING, n INT8);
  CREATE TABLE gcwin.gc_log (msg STRING, n INT8);
  INSERT INTO gcwin.gc_items SELECT g, 'v' || g::STRING, g FROM generate_series(1, 5000) g;
  INSERT INTO gcwin.gc_log SELECT 'seed', g FROM generate_series(1, 1000) g;
  ALTER DATABASE gcwin CONFIGURE ZONE USING gc.ttlseconds = $TTL;"
must c2s dev init-emulator -c "$CFG"
must c2s convert -c "$CFG"
must c2s schema apply -c "$CFG" --phase tables

step "2. Control: EXPORT older than gc.ttlseconds, no changefeed (expected to be rejected)"
TOLD=$(hlc); echo "  T_old = $TOLD; waiting ${WAIT}s"
changes c 1; sleep "$WAIT"; force_gc
if export_at "$TOLD" control; then
  record INFO "control: old EXPORT still succeeded (GC not enforced here) - the steps below are inconclusive"
else
  record PASS "control: EXPORT older than gc.ttlseconds is rejected"
fi

step "3. Probe A: changefeed at T0 left RUNNING, then EXPORT AS OF T0 after the TTL"
T0A=$(hlc); echo "  T0 = $T0A"
c2s changefeed create -c "$CFG" --cursor "$T0A" --dry-run | sed 's#gcwin/cdc/#gcwin/cdc-a/#' | crdb -d gcwin >/dev/null
for i in $(seq 1 $((WAIT / 15))); do changes a $((i % 9 + 2)); sleep 15; done
force_gc; show_pts
if export_at "$T0A" probe-a; then
  record INFO "probe A: running changefeed - EXPORT AS OF T0 still succeeded after the TTL"
else
  record INFO "probe A: running changefeed - EXPORT AS OF T0 rejected after the TTL (protection moved forward)"
fi
crdb -e "CANCEL JOBS ($(feeds cdc-a/))" >/dev/null 2>&1 || true

step "4. Procedure: changefeeds at T0, PAUSED; snapshot after the TTL; load; resume; replicate"
T0=$(hlc); echo "  T0 = $T0"
must c2s changefeed create -c "$CFG" --cursor "$T0"
must crdb -e "PAUSE JOBS ($(feeds cdc/))"
sleep 3; crdb --format=table -e "SELECT job_id, status, high_water_timestamp FROM [SHOW CHANGEFEED JOBS] WHERE description LIKE '%gcwin/cdc/%'"
for i in $(seq 1 $((WAIT / 15))); do changes b $((i % 9 + 2)); sleep 15; done
force_gc; show_pts
check "procedure: snapshot --t0 T0 succeeds after gc.ttlseconds" c2s snapshot -c "$CFG" --t0 "$T0"
share_extern
check "procedure: bulk load" c2s load -c "$CFG"
check "procedure: validate as of T0" c2s validate -c "$CFG" --as-of "$T0"
must crdb -e "RESUME JOBS ($(feeds cdc/))"
changes r 0
STOP=$(hlc)
check "procedure: resumed changefeeds caught up from T0" wait_flush "$STOP"
share_extern
check "procedure: replicate the changes since T0" c2s replicate -c "$CFG" --source files
check "procedure: validate after CDC (as of the last change)" c2s validate -c "$CFG" --as-of "$STOP"

step "5. Clean up"
crdb -e "CANCEL JOBS ($(feeds ""))" >/dev/null 2>&1 || true
restore
summary
[ "$FAILS" -eq 0 ]
