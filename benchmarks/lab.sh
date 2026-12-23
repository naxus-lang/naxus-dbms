#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
case "${1:-}" in
  report) exec python3 -B reports/render.py "${2:?specify result JSON}" ;;
  compare) exec python3 -B reports/render.py --baseline "${2:?specify baseline JSON}" "${3:?specify new JSON}" ;;
  scale-report) exec python3 -B reports/render.py "${2:?100k JSON}" --series "${3:?1M JSON}" "${4:?10M JSON}" ;;
  test) exec python3 -B -m unittest discover -s tests ;;
esac
mkdir -p out
python3 - <<'PY'
import secrets
from pathlib import Path
path = Path("out/lab.env")
keys = {line.partition("=")[0] for line in path.read_text().splitlines()} if path.exists() else set()
with path.open("a") as f:
    for key in ("PG", "MY", "ROOT", "ORA", "APP", "CH"):
        if "LAB_" + key not in keys:
            print(f"LAB_{key}=Nx9{secrets.token_hex(12)}", file=f)
PY
compose() {
    docker compose --env-file out/lab.env -f docker/compose.yaml "$@"
}
measure() {
    mode=$1
    shift
    if [ "$mode" = run ]; then
        id=$(python3 -c 'import secrets; print("art_" + secrets.token_hex(5))')
    elif [ "$mode" = scale ]; then
        id=$(cat "out/scale-$1")
        set -- --rows "$1"
    else
        if [ ! -s out/last ]; then
            echo "Run sh lab.sh run first." >&2
            exit 1
        fi
        id=$(cat out/last)
    fi
    python3 -B -c 'import sys; from datasets.articles import table_name; table_name(sys.argv[1])' "$id"
    case "$mode" in
        analytics|internal|scale) compose up -d pg mysql oracle clickhouse ;;
        *) compose up -d pg mysql oracle ;;
    esac
    base="out/$id-$mode-$(date +%Y%m%d-%H%M%S)-$$"
    compose run --rm -T client run.py "$mode" "$id" "$@" >"$base.json.tmp"
    python3 -B reports/render.py "$base.json.tmp" >"$base.md.tmp"
    mv "$base.json.tmp" "$base.json"
    mv "$base.md.tmp" "$base.md"
    if [ "$mode" = run ]; then
        printf '%s\n' "$id" >out/last.tmp
        mv out/last.tmp out/last
    fi
    printf '%s\n' "$base.json" "$base.md"
}
scale_lab() {
    case "$2" in
        100000|1000000|10000000) ;;
        *) echo "Specify 100000, 1000000 or 10000000 rows." >&2; exit 2 ;;
    esac
    file="out/scale-$2"
    if [ "$1" = scale-prepare ]; then
        if [ ! -f "$file" ]; then
            python3 -c 'import secrets, sys; open(sys.argv[1], "x").write("art_" + secrets.token_hex(5) + "\n")' "$file"
        fi
        compose up -d pg mysql oracle clickhouse
        compose run --rm -T client -m workloads.scale "$(cat "$file")" "$2"
    elif [ -s "$file" ]; then
        measure scale "$2"
    else
        echo "Run sh lab.sh scale-prepare $2 first." >&2
        exit 1
    fi
}
study() {
    op=$1
    rows=$2
    case "$op:$rows" in
        joins:100000|joins:1000000|joins:10000000|textscan:100000|textscan:1000000|writers:1000000|ducktext:100000) ;;
        *) echo "Expected joins 100000/1000000/10000000, textscan 100000/1000000, ducktext 100000 or writers 1000000." >&2; exit 2 ;;
    esac
    if [ "$op" = ducktext ]; then
        set --
    else
        if [ ! -s "out/scale-$rows" ]; then
            echo "Run sh lab.sh scale-prepare $rows first." >&2
            exit 1
        fi
        set -- "$(cat "out/scale-$rows")"
        if [ "$op" = writers ]; then
            compose up -d pg mysql oracle
        else
            set -- "$@" "$rows"
            compose up -d pg mysql oracle clickhouse
        fi
    fi
    base="out/$op-$rows-$(date +%Y%m%d-%H%M%S)-$$"
    python3 -B -m reports.study "$base" docker compose --env-file out/lab.env -f docker/compose.yaml \
        run --rm -T client -m "workloads.$op" "$@"
}
case "${1:-}" in
    up) compose up -d pg mysql oracle ;;
    ps) compose ps -a ;;
    stop) compose stop ;;
    build) compose build client ;;
    run|verify|analytics|internal) measure "$1" ;;
    scale-prepare|scale) scale_lab "$1" "${2:-}" ;;
    joins|textscan|writers|ducktext) study "$1" "${2:-}" ;;
    mixed|writecost)
        case "$#:$1:${2:-}" in
            1:mixed:|1:writecost:|2:writecost:reverse) ;;
            *) echo "Expected mixed or writecost [reverse]" >&2; exit 2 ;;
        esac
        if [ "$1" = mixed ]; then
            compose up -d pg
        else
            compose up -d pg mysql
        fi
        base="out/$1-$(date +%Y%m%d-%H%M%S)-$$"
        mode=$1
        shift
        python3 -B -m reports.study "$base" docker compose --env-file out/lab.env -f docker/compose.yaml \
            run --rm -T client -m "workloads.$mode" "$@"
        ;;
    all)
        compose build client
        trap 'compose stop' EXIT
        measure run
        compose stop
        measure verify
        measure analytics
        measure internal
        ;;
    *) echo "usage: sh lab.sh all|build|up|ps|stop|run|verify|analytics|internal|scale-prepare|scale|scale-report|joins|textscan|writers|ducktext|mixed|writecost|report|compare|test" >&2; exit 2 ;;
esac
