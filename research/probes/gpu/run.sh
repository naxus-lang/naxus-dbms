#!/bin/sh
set -eu
cd "$(dirname "$0")"

case "${1:-}" in
  build)
    python3 -B aggregate.py prepare
    for target in aggregate plans pages; do
      xcrun clang++ -O3 -std=c++17 -Wall -Wextra -Werror -fobjc-arc \
        -framework Foundation -framework Metal "$target.mm" -o "out/$target"
    done
    ;;
  measure)
    for i in 1 2 3; do
      out/aggregate out/columns.bin >"out/aggregate-$i.csv"
      out/plans >"out/search-$i.csv"
    done
    ;;
  report)
    python3 -B aggregate.py out/aggregate-1.csv out/aggregate-2.csv out/aggregate-3.csv
    python3 -B plans.py out/search-1.csv out/search-2.csv out/search-3.csv
    ;;
  *)
    echo 'usage: sh research/probes/gpu/run.sh build|measure|report' >&2
    exit 2
    ;;
esac
