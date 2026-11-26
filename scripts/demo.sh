#!/usr/bin/env bash
# Guided demonstration. Run from anywhere: bash scripts/demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=$(mktemp -d)
trap 'rm -rf "$OUT"' EXIT

step() { printf '\n=== %s ===\n' "$1"; }
mr() { python3 -m mapreduce run "$@"; }

step "1. Word count (2 workers, 2 reducers, small splits)"
mr wordcount -i data/os_intro.txt data/ipc.txt -o "$OUT/wc" -w 2 -r 2 --split-size 60 -v
echo "first results:"; sort -t, -k2,2nr -k1,1 "$OUT"/wc/part-*.jsonl | head -5

step "2. A worker is killed with SIGKILL: the task is run again"
mr wordcount -i data/*.txt -o "$OUT/crash" -w 2 --split-size 60 --inject crash:map:1 -v

step "3. A worker hangs: the master detects the timeout"
mr wordcount -i data/*.txt -o "$OUT/hang" -w 2 --split-size 60 --inject hang:reduce:0 --timeout 1 -v

step "4. A task always fails: the job fails cleanly"
if mr wordcount -i data/*.txt -o "$OUT/fail" -w 2 --inject error:map:0:99; then
    echo "unexpected success"; exit 1
fi 2>&1 | grep -E 'attempt|^error|^RuntimeError'

step "5. Inverted index"
mr inverted_index -i data/*.txt -o "$OUT/index" -w 2 -r 1 >/dev/null
grep -E '^\["(process|kernel|pipe)",' "$OUT/index/part-00000.jsonl"

step "6. Distributed grep"
mr grep -p pattern=kernel -i data/*.txt -o "$OUT/grep" -w 2 >/dev/null
cat "$OUT"/grep/part-*.jsonl

step "7. K-means clustering (AI example)"
python3 -m examples.kmeans data/points.csv -k 3 -w 2

echo; echo "Demo finished successfully."
