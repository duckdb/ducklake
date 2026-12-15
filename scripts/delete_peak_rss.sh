#!/usr/bin/env bash
# Peak RSS of a DuckLake DELETE next to a native DuckDB DELETE of the same rows.
#
# DuckLake used to collect the deleted positions of each data file in memory DuckDB doesn't track, about 95 bytes
# per deleted row. memory_limit didn't cover it and it couldn't spill, so a big enough DELETE grew past a container's
# memory and got OOM killed instead of failing with an Out of Memory Error. A native DELETE of the same rows stays
# under memory_limit.
#
# usage: delete_peak_rss.sh <duckdb binary> <rows> [cgroup MemoryMax, eg 1500M]
#
# The table is one data file of <rows> rows and the DELETE removes the even ids, so rows/2 of them. Each statement
# runs in a fresh process on a fresh copy of the lake. With a MemoryMax the statements run in a systemd user scope
# with that much memory and no swap, which is roughly what a pod gets: memory_limit=1GB with a 1500M cap OOM killed
# the DuckLake DELETE of 20M rows, and the native one passed.
#
# Env: MEMORY_LIMIT (default 1GB), THREADS (default 4), WORK_DIR (default $TMPDIR or /tmp).
set -euo pipefail
BIN=$1; N=$2; CAP=${3:-}
W=$(realpath -m "${WORK_DIR:-${TMPDIR:-/tmp}}/ducklake-delete-peak-rss/rows-$N")
LIMIT=${MEMORY_LIMIT:-1GB}; THREADS=${THREADS:-4}
PRE="SET memory_limit='$LIMIT'; SET threads=$THREADS;"

if [ ! -d "$W/seed" ]; then
  mkdir -p "$W/seed"
  "$BIN" -no-agent -c "$PRE
    ATTACH 'ducklake:$W/seed/meta.ducklake' AS lake (DATA_PATH '$W/seed/files/');
    CREATE TABLE lake.t AS SELECT i AS id, 0 AS v FROM range($N) r(i);
    ATTACH '$W/seed/native.duckdb' AS nat;
    CREATE TABLE nat.t AS SELECT i AS id, 0 AS v FROM range($N) r(i);
    SELECT count(*) AS files FROM ducklake_list_files('lake', 't');" >/dev/null
fi

run() { # name, sql
  rm -rf "$W/run"; cp -r "$W/seed" "$W/run"
  local wrap=()
  [ -n "$CAP" ] && wrap=(systemd-run --user --scope -q -p MemoryMax=$CAP -p MemorySwapMax=0)
  local out rc=0
  out=$( { "${wrap[@]}" /usr/bin/time -f 'maxrss_kb=%M wall=%e' "$BIN" -no-agent -c "$PRE SET temp_directory='$W/run/spill'; $2" >/dev/null; } 2>&1 ) || rc=$?
  local rss=$(grep -o 'maxrss_kb=[0-9]*' <<<"$out" | cut -d= -f2)
  printf '%-10s rows=%-9s deleted=%-9s rc=%-3s peak_rss_mib=%-6s %s\n' "$1" "$N" "$((N/2))" "$rc" "$(( ${rss:-0} / 1024 ))" \
    "$(grep -o 'wall=[0-9.]*' <<<"$out")$( [ $rc -ne 0 ] && grep -v maxrss <<<"$out" | tail -2 | tr '\n' ' ')"
}

LAKE="ATTACH 'ducklake:$W/run/meta.ducklake' AS lake (DATA_PATH '$W/run/files/', OVERRIDE_DATA_PATH true);"
NAT="ATTACH '$W/run/native.duckdb' AS nat;"
run lake_scan   "$LAKE SELECT count(*) FROM lake.t WHERE id % 2 = 0;"
run lake_delete "$LAKE DELETE FROM lake.t WHERE id % 2 = 0;"
run nat_delete  "$NAT DELETE FROM nat.t WHERE id % 2 = 0;"
