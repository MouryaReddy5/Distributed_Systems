#!/usr/bin/env bash
# Run one package's test suite many times to find flaky failures.
#
#   scripts/stress.sh <package-dir> <runs> <parallel> [go test flags...]
#
# Example: scripts/stress.sh ./raft 30 3 -race
#
# The test binary is built once (with any flags given, e.g. -race) and then
# run <runs> times, <parallel> at a time. Each run's full output is kept in
# $STRESS_OUT (default: a fresh temp directory) as run-<n>.log, and failing
# runs are listed at the end. Running several copies at once adds CPU
# contention, which shakes out timing bugs, but it also slows every run
# down; keep <parallel> well below the number of CPUs.
#
# Set STRESS_RUN to pass a -test.run pattern, e.g. STRESS_RUN='3D'.
set -euo pipefail

if [ $# -lt 3 ]; then
	echo "usage: $0 <package-dir> <runs> <parallel> [go test flags...]" >&2
	exit 2
fi
pkg=$1 runs=$2 par=$3
shift 3
GO=${GO:-go}
out=${STRESS_OUT:-$(mktemp -d "${TMPDIR:-/tmp}/stress.XXXXXX")}
mkdir -p "$out"
bin="$out/test.bin"

"$GO" test -c -o "$bin" "$@" "$pkg"

runone() {
	local n=$1
	local args=(-test.count=1 -test.v -test.timeout=30m)
	if [ -n "${STRESS_RUN:-}" ]; then args+=(-test.run "$STRESS_RUN"); fi
	# Run from the package directory, like go test does.
	if (cd "$PKGDIR" && "$BIN" "${args[@]}") >"$OUT/run-$n.log" 2>&1; then
		echo "run $n: ok"
	else
		echo "run $n: FAIL"
	fi
}
export -f runone
export BIN="$bin" OUT="$out" PKGDIR="$(cd "$pkg" && pwd)" STRESS_RUN="${STRESS_RUN:-}"

start=$(date +%s)
seq 1 "$runs" | xargs -P "$par" -I{} bash -c 'runone {}' | tee "$out/summary.txt"
end=$(date +%s)

fails=$(grep -c FAIL "$out/summary.txt" || true)
echo "package $pkg: $runs runs, $fails failed, ${par} in parallel, wall time $((end - start))s" | tee -a "$out/summary.txt"
if [ "$fails" -gt 0 ]; then
	echo "failing logs:"
	grep FAIL "$out/summary.txt" | sed -E "s|run ([0-9]+): FAIL|  $out/run-\1.log|"
	exit 1
fi
