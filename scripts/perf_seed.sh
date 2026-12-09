#!/usr/bin/env bash
# Add rows to perf.items in batches (each batch is its own transaction).
#   scripts/perf_seed.sh <total_rows> [batch_rows]      e.g. scripts/perf_seed.sh 10000000
# Re-running adds more rows after the current max(seq), so 10M can grow to 50M later.
# Parallel: give each run its own range with START (rows go to seq START+1 .. START+total), e.g.
#   for i in 0 1 2 3; do START=$((i * 2500000)) ./perf_seed.sh 2500000 & done; wait
# Needs: CSQL, a cockroach sql command as root, e.g.
#   export CSQL="cockroach sql --certs-dir=/var/lib/cockroach/certs --host=$IP"
set -euo pipefail
TOTAL=${1:?total rows}; BATCH=${2:-100000}
: "${CSQL:?set CSQL to a cockroach sql command (root)}"
START=${START:-$($CSQL -d perf --format=csv -e "SELECT coalesce(max(seq), 0) FROM items" | tail -1)}
echo "adding $TOTAL rows after seq $START, $BATCH per transaction"
t0=$(date +%s); done_rows=0
while [ "$done_rows" -lt "$TOTAL" ]; do
  n=$(( TOTAL - done_rows < BATCH ? TOTAL - done_rows : BATCH ))
  a=$(( START + done_rows + 1 )); b=$(( a + n - 1 ))
  $CSQL -d perf -e "
    INSERT INTO items (seq, customer, status, amount, created_at, updated_at, attrs, note)
    SELECT g,
           'cust-' || (g % 100000)::STRING,
           (ARRAY['new','paid','shipped','delivered','returned'])[1 + g % 5],
           ((g % 100000) / 100.0 + 0.99)::DECIMAL(12,2),
           now() - (g % 86400)::INT8 * INTERVAL '1 second',
           now(),
           json_build_object('region', 'r' || (g % 20)::STRING, 'score', (g % 1000) / 10.0, 'tags', json_build_array('a', 'b')),
           repeat(md5(g::STRING), 4)
    FROM generate_series($a, $b) AS g" > /dev/null
  done_rows=$(( done_rows + n ))
  el=$(( $(date +%s) - t0 ))
  printf "\r  %'d / %'d rows  (%ds, %d rows/s)   " "$done_rows" "$TOTAL" "$el" "$(( done_rows / (el > 0 ? el : 1) ))"
done
echo; echo "done in $(( $(date +%s) - t0 ))s"
