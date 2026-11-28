#!/usr/bin/env bash
# Runs one MapReduce job with a coordinator and three workers on the sample
# data, then checks the result against the sequential implementation.
#
#   scripts/demo.sh [app]          app: wordcount (default), invindex, faulty
#   MR_TCP=127.0.0.1:7777 ...      use TCP instead of a Unix socket
#   MR_FAULTY=1 ...                restart workers that crash (for app=faulty)
set -euo pipefail
cd "$(dirname "$0")/.."

APP=${1:-wordcount}
REF_APP=$APP
[ "$APP" = faulty ] && REF_APP=wordcount # faulty computes word count
NREDUCE=3
OUT="out/$APP"
SOCK="/tmp/mapreduce-demo-$$.sock"
TIMEOUT=10s
[ -n "${MR_FAULTY:-}" ] && TIMEOUT=1s

if [ -n "${MR_TCP:-}" ]; then
  ADDR=(-tcp "$MR_TCP")
else
  ADDR=(-socket "$SOCK")
fi

rm -rf "out/$APP"
mkdir -p "$OUT/job"

bin/sequential -app "$REF_APP" -out "$OUT/expected.txt" data/*.txt

bin/coordinator -app "$APP" -nreduce "$NREDUCE" -dir "$OUT/job" -timeout "$TIMEOUT" \
  "${ADDR[@]}" data/*.txt 2>"$OUT/coordinator.log" &
COORD=$!

pids=()
for i in 1 2 3; do
  if [ -n "${MR_FAULTY:-}" ]; then
    # Like a cluster manager: restart a worker whenever it dies. A worker
    # exits 0 only once the job is done (or the coordinator is gone).
    (
      until bin/worker "${ADDR[@]}" -id "worker-$i"; do
        echo "worker-$i died (status $?); restarting" >&2
      done
    ) 2>"$OUT/worker-$i.log" &
  else
    bin/worker "${ADDR[@]}" -id "worker-$i" 2>"$OUT/worker-$i.log" &
  fi
  pids+=($!)
done

wait "$COORD"
for p in "${pids[@]}"; do wait "$p"; done

echo "coordinator summary:"
grep -v '^coordinator:' "$OUT/coordinator.log" | sed 's/^/  /'
echo "output files: $(cd "$OUT/job" && ls mr-out-* | tr '\n' ' ')"
if [ -n "${MR_FAULTY:-}" ]; then
  echo "worker restarts after injected crashes: $(cat "$OUT"/worker-*.log | grep -c 'restarting' || true)"
fi

LC_ALL=C sort "$OUT"/job/mr-out-* >"$OUT/actual.txt"
LC_ALL=C sort "$OUT/expected.txt" -o "$OUT/expected.txt"
if diff -q "$OUT/expected.txt" "$OUT/actual.txt" >/dev/null; then
  echo "PASS: $APP output ($(wc -l <"$OUT/actual.txt" | tr -d ' ') lines) matches the sequential reference"
else
  echo "FAIL: $APP output differs from the sequential reference"
  diff "$OUT/expected.txt" "$OUT/actual.txt" | head -20
  exit 1
fi
