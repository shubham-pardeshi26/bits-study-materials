#!/usr/bin/env bash
# Diff the RESULT lines of the three runs (timings and plans are allowed to differ).
cd "$(dirname "$0")/output/logs" || exit 1
for l in python java scala; do grep '^RESULT|' "$l.log" > "$l.result" || { echo "missing/empty $l.log"; exit 1; }; done
ok=0
for l in java scala; do
  if diff -q python.result "$l.result" >/dev/null; then echo "python == $l  OK ($(wc -l < python.result) RESULT lines)"
  else echo "python != $l  DIFFERENT:"; diff python.result "$l.result" | head -20; ok=1; fi
done
exit $ok
