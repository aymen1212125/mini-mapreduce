#!/usr/bin/env bash
# Look at the framework with Linux tools while it is running (Linux / WSL).
# A worker is made to hang on purpose, so we have time to observe.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=$(mktemp -d)
MASTER=""
cleanup() {
    [ -n "$MASTER" ] && kill -INT "$MASTER" 2>/dev/null || true
    wait 2>/dev/null || true
    rm -rf "$OUT"
}
trap cleanup EXIT

# `set -m` gives the background job its own process group and keeps SIGINT usable.
set -m
python3 -m mapreduce run wordcount -i data/*.txt -o "$OUT/out" -w 3 \
    --split-size 1000000 --inject hang:map:0:99 --timeout 60 >/dev/null 2>&1 &
MASTER=$!
set +m
sleep 1

WORKERS=$(xargs < /proc/$MASTER/task/$MASTER/children)

echo "=== Master and workers (PID, PPID, state, kernel wait channel) ==="
ps -ww -o pid,ppid,pgid,stat,wchan:20,cmd -p "$(echo $MASTER $WORKERS | tr ' ' ',')"

for pid in $MASTER $WORKERS; do
    echo; echo "=== /proc/$pid/status ==="
    grep -E '^(Name|State|Pid|PPid|Threads|VmRSS|voluntary_ctxt_switches)' /proc/$pid/status
    echo "--- open file descriptors"
    ls -l /proc/$pid/fd | awk 'NR>1 {print $(NF-2), $(NF-1), $NF}'
done

echo
echo "Reading the output: sockets are the master<->worker channels"
echo "(multiprocessing.Pipe(duplex=True) is a Unix socket pair on Linux)."
echo "State S means sleeping: waiting without using the CPU."
echo "Now sending SIGINT to the master (like Ctrl+C)..."
kill -INT "$MASTER"
wait "$MASTER" && code=0 || code=$?
MASTER=""
sleep 0.5
echo "master exit code: $code (130 = interrupted)"
for pid in $WORKERS; do
    if [ -d /proc/$pid ]; then echo "worker $pid still exists"; else echo "worker $pid is gone"; fi
done
