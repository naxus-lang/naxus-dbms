#!/bin/sh
# Run from naxus-dbms. Keep each process's raw trials and environment separate.
set -eu
dir=research/probes/query
out=$(mktemp -d "${TMPDIR:-/tmp}/nxquery.XXXXXX")
echo "$out"
mode=${1:-metal}
case "$mode" in
    metal) runs="metal limited cpu" ;;
    cpu|auto) runs="$mode" ;;
    *) echo "usage: sh $dir/run.sh [metal|cpu|auto]" >&2; exit 2 ;;
esac
{
    sw_vers
    /usr/bin/clang++ --version
    git rev-parse HEAD
    shasum "$dir"/* tests/research/check_query.py
} > "$out/environment"
/usr/bin/clang++ -std=c++17 -O3 -Wall -Wextra -Werror -fobjc-arc \
    -framework Metal -framework Foundation "$dir/probe.mm" -o "$out/probe"
for run in $runs; do
    "$out/probe" "$dir/query.metal" "$run" > "$out/$run.csv" 2> "$out/$run.log" || {
        cat "$out/$run.log" >&2
        exit 1
    }
    cat "$out/$run.log"
    backend=cpu
    if [ "$run" = metal ] || { [ "$run" = auto ] && ! grep -q 'device=none' "$out/$run.log"; }; then
        backend=metal
    fi
    python3 -B tests/research/check_query.py "$backend" "$out/$run.csv" > "$out/$run.txt"
done
