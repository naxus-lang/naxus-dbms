"""PostgreSQL access-path study in one fresh temporary table per condition."""
import argparse
from itertools import product
import json
from pathlib import Path
from statistics import median
import subprocess as sp

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT/"out/access.json"
ROWS = 100000
COUNTS = (100, 1000, 10000, 50000, 99900)
LAYOUTS = ("cluster", "scatter")
QUERIES = ("score", "body")
MODES = ("auto", "index", "seq")
ROUNDS = 6
WARM = 2


def check(ok, context):
    if not ok:
        raise ValueError(context)


def expected(n, query):
    return [n, sum(i % 97 for i in range(n)), sum(65+i % 26 for i in range(n)) if query == "body" else 0]


def script(n, layout, trial):
    # A permutation of the same logical rows, including the same public IDs.
    logical = "i" if layout == "cluster" else "(i::bigint * 7919 % 100000)::int"
    commands = [f"""
        SET temp_buffers = '128MB';
        SET max_parallel_workers_per_gather = 0;
        SET jit = off;
        CREATE TEMP TABLE articles (id int PRIMARY KEY, pub boolean NOT NULL,
                                    score int NOT NULL, body text NOT NULL);
        INSERT INTO pg_temp.articles
          SELECT id, id < {n}, id % 97, repeat(chr(65 + id % 26),512)
          FROM (SELECT i, {logical} AS id FROM generate_series(0,{ROWS-1}) AS g(i)) s
          ORDER BY i;
        CREATE INDEX by_pub ON pg_temp.articles(pub);
        ALTER TABLE pg_temp.articles ALTER COLUMN pub SET STATISTICS 1000;
        ANALYZE pg_temp.articles;
        SELECT json_build_array(current_setting('server_version'),pg_relation_size('pg_temp.articles'),
          pg_relation_size('pg_temp.by_pub'),pg_total_relation_size('pg_temp.articles'),
          count(*), count(DISTINCT split_part(trim(both '()' from ctid::text), ',', 1)) FILTER (WHERE pub))
          FROM pg_temp.articles;
    """]
    schedule = []
    for turn in range(-WARM, ROUNDS):
        for query in (QUERIES if (turn+trial) % 2 == 0 else QUERIES[::-1]):
            projection = "sum(ascii(body))" if query == "body" else "0"
            select = f"SELECT count(*),sum(score),{projection} FROM pg_temp.articles WHERE pub"
            order = MODES[turn % 3:] + MODES[:turn % 3]
            for mode in (order if trial == 0 else order[::-1]):
                commands.append(f"SET enable_seqscan = {'off' if mode == 'index' else 'on'};")
                for kind in ("indexscan", "bitmapscan", "indexonlyscan"):
                    commands.append(f"SET enable_{kind} = {'off' if mode == 'seq' else 'on'};")
                if turn == -WARM:
                    commands.append(select.replace("SELECT ", "SELECT json_build_array(").replace(
                        " FROM ", ") FROM ")+";")
                commands.append("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) "+select+";")
                schedule.append((turn, query, mode))
    return "\n".join(commands), schedule


def psql(sql):
    cmd = ["docker", "compose", "--env-file", "out/lab.env", "-f", "docker/compose.yaml",
           "exec", "-T", "pg", "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "lab"]
    return sp.run(cmd, input=sql, cwd=ROOT, text=True, stdout=sp.PIPE, check=True, timeout=180).stdout


def run(n, layout, trial):
    sql, schedule = script(n, layout, trial)
    output = psql(sql)
    decoder, offset = json.JSONDecoder(), 0

    def take():
        nonlocal offset
        while offset < len(output) and output[offset].isspace():
            offset += 1
        data, offset = decoder.raw_decode(output, offset)
        return data

    version, heap, index, total, count, pages = take()
    check(count == ROWS and 0 < pages <= n, (count, pages))
    samples = []
    for turn, query, mode in schedule:
        if turn == -WARM:
            check(take() == expected(n, query), (n, layout, query, mode))
        entry, = take()
        scan, = entry["Plan"]["Plans"]
        kind = scan["Node Type"]
        check(kind in ("Seq Scan", "Index Scan", "Bitmap Heap Scan"), kind)
        check(scan["Actual Rows"] == n and scan["Actual Loops"] == 1, (n, scan["Actual Rows"]))
        if kind != "Seq Scan":
            node = scan if kind == "Index Scan" else scan["Plans"][0]
            check(node["Index Name"] == "by_pub", node["Index Name"])
        if turn >= 0:
            samples.append([turn, query, mode, kind, entry["Execution Time"],
                            scan["Local Hit Blocks"], scan["Local Read Blocks"]])
    check(not output[offset:].strip(), "unexpected output")
    return dict(trial=trial, n=n, layout=layout, version=version, heap=heap, index=index, total=total,
                pages=pages, samples=samples)


def report(data):
    series, plans, metadata = {}, {}, {}
    for item in data:
        t, n, layout = (item[k] for k in ("trial", "n", "layout"))
        case = n, layout
        meta = tuple(item[k] for k in ("version", "heap", "index", "total", "pages"))
        check(metadata.setdefault(case, meta) == meta, (case, meta))
        for turn, query, mode, kind, ms, hits, reads in item["samples"]:
            key = case, t, turn, query, mode
            check(key not in series and ms > 0 and hits > 0 and reads >= 0, key)
            plan = {"Seq Scan": "S", "Index Scan": "I", "Bitmap Heap Scan": "B"}[kind]
            if mode != "auto":
                check((mode == "seq") == (plan == "S"), (key, plan))
            plans.setdefault((case, mode), set()).add(plan)
            series[key] = ms
    cases = list(product(COUNTS, LAYOUTS))
    check(set(series) == set(product(cases, range(2), range(ROUNDS), QUERIES, MODES)), "coverage")
    print("| 公開率 | 配置 | 公開行を含むページ数 | 自動 / 索引指定 | 点数のみ 索引 / 走査 ms | 本文参照 索引 / 走査 ms |")
    print("|---:|---|---:|---|---:|---:|")
    for case in cases:
        n, layout = case
        label = "集中" if layout == "cluster" else "散在"
        kinds = " / ".join("".join(sorted(plans[case, m])) for m in ("auto", "index"))
        cells = []
        for q in QUERIES:
            cells.append(" / ".join(f"{median(series[case,t,r,q,m] for t in range(2) for r in range(ROUNDS)):.3f}"
                                    for m in ("index", "seq")))
        print(f"| {n/1000:g}% | {label} | {metadata[case][-1]:,} | {kinds} | "+" | ".join(cells)+" |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", action="store_true")
    if parser.parse_args().report:
        report(json.loads(OUT.read_text()))
    else:
        data = []
        order = list(product(COUNTS, LAYOUTS))
        for trial in range(2):
            for n, layout in (order if trial == 0 else order[::-1]):
                data.append(run(n, layout, trial))
                print(trial, n, layout, data[-1]["pages"], flush=True)
        report(data)
        OUT.write_text(json.dumps(data, indent=1)+"\n")
