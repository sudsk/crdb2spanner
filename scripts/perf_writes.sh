#!/usr/bin/env bash
# Steady CDC write load on perf.items for a fixed time, through one long-lived SQL session.
#   scripts/perf_writes.sh <rows_per_second> <seconds> [rows_per_statement]
#   e.g. scripts/perf_writes.sh 1000 300
# Every second: UPDATEs of contiguous seq ranges (90% of the rows) and new INSERTs (10%).
# Prints the statements it sent; the CockroachDB console shows the achieved rate.
# Needs CSQL as for perf_seed.sh.
set -euo pipefail
RATE=${1:?rows per second}; SECS=${2:?seconds}; B=${3:-100}
: "${CSQL:?set CSQL to a cockroach sql command (root)}"
MAXSEQ=$($CSQL -d perf --format=csv -e "SELECT max(seq) FROM items" | tail -1)
STMTS=$(( RATE / B > 0 ? RATE / B : 1 ))
echo "~$(( STMTS * B )) rows/s for ${SECS}s ($STMTS statements of $B rows a second); max seq $MAXSEQ"
next_new=$(( MAXSEQ + 1 ))
n=0   # statements sent so far: every 10th is an INSERT, across seconds
gen() {
  local end=$(( $(date +%s) + SECS )) i
  while [ "$(date +%s)" -lt "$end" ]; do
    local tick=$(date +%s%N)
    for (( i = 0; i < STMTS; i++ )); do
      n=$(( n + 1 ))
      if (( n % 10 == 0 )); then
        echo "INSERT INTO items (seq, customer, status, amount, attrs, note)
              SELECT g, 'cust-' || (g % 100000)::STRING, 'new', 1.00, '{\"src\": \"perf\"}', 'new row'
              FROM generate_series($next_new, $(( next_new + B - 1 ))) AS g;"
        next_new=$(( next_new + B ))
      else
        local a=$(( (RANDOM * 32768 + RANDOM) % (MAXSEQ - B) + 1 ))
        echo "UPDATE items SET amount = amount + 1, status = 'paid', updated_at = now()
              WHERE seq >= $a AND seq < $(( a + B ));"
      fi
    done
    local spent=$(( ($(date +%s%N) - tick) / 1000000 ))
    if (( spent < 1000 )); then sleep "$(awk "BEGIN{print (1000 - $spent) / 1000}")"; fi
  done
}
gen | $CSQL -d perf > /dev/null
echo "finished"
