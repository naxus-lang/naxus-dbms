"""Server-side PostgreSQL replay. Independently vary point-read projection and scan frequency."""
import argparse
from itertools import product
import json
from statistics import median

from workloads.access import ROOT, ROWS, WARM, ROUNDS, check, psql

OUT = ROOT/"out/body-access.json"
CASES = tuple(product((0, 20, 100), (0, 1, 4)))
LAYOUTS = ("together", "separate")
SETUP = """
SET temp_buffers = '256MB';
SET max_parallel_workers_per_gather = 0;
SET jit = off;
CREATE TEMP TABLE articles(id int PRIMARY KEY, score int NOT NULL, rev int NOT NULL, body text NOT NULL);
CREATE TEMP TABLE summary(id int PRIMARY KEY, score int NOT NULL, rev int NOT NULL);
CREATE TEMP TABLE payload(id int PRIMARY KEY, body text NOT NULL);
INSERT INTO pg_temp.articles SELECT i, i%97, 0, repeat(chr(65+i%26),512) FROM generate_series(0,99999) g(i);
INSERT INTO pg_temp.summary SELECT id,score,rev FROM pg_temp.articles ORDER BY id;
INSERT INTO pg_temp.payload SELECT id,body FROM pg_temp.articles ORDER BY id;
ANALYZE pg_temp.articles;
ANALYZE pg_temp.summary;
ANALYZE pg_temp.payload;
CREATE FUNCTION pg_temp.batch(split boolean, rate int, scans int, seed int) RETURNS json
LANGUAGE plpgsql AS $$
DECLARE
    start_at timestamptz;
    k int;
    s int;
    txt text;
    result bigint := 0;
    subtotal bigint;
    reads int := 0;
    details int := 0;
BEGIN
    start_at := clock_timestamp();
    FOR i IN 0..499 LOOP
        k := (i*7919 + seed) % 100000;
        IF i%5=4 THEN
            IF split THEN
                UPDATE pg_temp.summary SET rev=rev+1 WHERE id=k RETURNING id INTO STRICT s;
            ELSE
                UPDATE pg_temp.articles SET rev=rev+1 WHERE id=k RETURNING id INTO STRICT s;
            END IF;
        ELSE
            IF (reads%5)*20 < rate THEN
                IF split THEN
                    SELECT a.score,p.body INTO STRICT s,txt
                      FROM pg_temp.summary a JOIN pg_temp.payload p USING(id) WHERE a.id=k;
                ELSE
                    SELECT score,body INTO STRICT s,txt FROM pg_temp.articles WHERE id=k;
                END IF;
                details := details + 1;
                result := result + octet_length(txt) + ascii(txt);
            ELSE
                IF split THEN
                    SELECT score INTO STRICT s FROM pg_temp.summary WHERE id=k;
                ELSE
                    SELECT score INTO STRICT s FROM pg_temp.articles WHERE id=k;
                END IF;
            END IF;
            reads := reads + 1;
        END IF;
        result := result + s;
        IF scans > 0 THEN
            IF (i+1) % (500/scans)=0 THEN
                IF split THEN
                    SELECT sum(score) INTO subtotal FROM pg_temp.summary;
                ELSE
                    SELECT sum(score) INTO subtotal FROM pg_temp.articles;
                END IF;
                result := result + subtotal;
            END IF;
        END IF;
    END LOOP;
    RETURN json_build_array(extract(epoch FROM clock_timestamp()-start_at)*1000, result, details);
END $$;
"""
VERIFY = """
SELECT json_build_array(count(*), sum(a.rev),
    count(*) FILTER(WHERE a.rev<>s.rev OR a.score<>s.score OR a.body<>p.body),
    pg_total_relation_size('pg_temp.articles'),
    pg_total_relation_size('pg_temp.summary')+pg_total_relation_size('pg_temp.payload'))
FROM pg_temp.articles a JOIN pg_temp.summary s USING(id) JOIN pg_temp.payload p USING(id);
"""
TOTAL = sum(i % 97 for i in range(ROWS))


def expected(rate, scans, seed):
    result = scans*TOTAL
    reads = 0
    for i in range(500):
        k = (i*7919 + seed) % ROWS
        if i % 5 == 4:
            result += k
        else:
            if reads % 5 * 20 < rate:
                result += 512+65+k % 26
            reads += 1
            result += k % 97
    return result


def schedule(trial):
    for turn in range(-WARM, ROUNDS):
        for j, (rate, scans) in enumerate(CASES if trial == 0 else CASES[::-1]):
            seed = ((turn+WARM)*1559 + trial*43) % ROWS
            for name in (LAYOUTS if (j+turn+trial) % 2 == 0 else LAYOUTS[::-1]):
                yield turn, rate, scans, seed, name


def run(trial):
    order = list(schedule(trial))
    commands = [SETUP, VERIFY]
    for turn, rate, scans, seed, name in order:
        split = "true" if name == "separate" else "false"
        commands.append(f"SELECT pg_temp.batch({split},{rate},{scans},{seed});")
    records = list(map(json.loads, psql("\n".join(commands+[VERIFY])).splitlines()))
    check(len(records) == len(order)+2, len(records))
    return dict(before=records[0], after=records[-1], samples=[[*k,*v] for k, v in zip(order, records[1:-1])])


def report(trials):
    check(len(trials) == 2, "trials")
    samples = {}
    for t, trial in enumerate(trials):
        check(trial["before"][:3] == [ROWS,0,0], "initial data")
        check(trial["after"][:3] == [ROWS,100*len(CASES)*(WARM+ROUNDS),0], "updates")
        check([tuple(row[:5]) for row in trial["samples"]] == list(schedule(t)), "schedule")
        for turn, rate, scans, seed, name, ms, result, details in trial["samples"]:
            check(result == expected(rate, scans, seed) and details == rate*4 and ms > 0, (rate, scans, seed))
            if turn >= 0:
                samples[t,turn,rate,scans,name] = ms
    print("| 本文取得率 | 集計回数 | 同居 ms | 分離 ms | 分離が短い回数 |")
    print("|---:|---:|---:|---:|---:|")
    for rate, scans in CASES:
        pairs = [(samples[t,i,rate,scans,"together"],samples[t,i,rate,scans,"separate"])
                 for t in range(2) for i in range(ROUNDS)]
        a, b = map(median, zip(*pairs))
        print(f"| {rate}% | {scans} | {a:.3f} | {b:.3f} | {sum(y<x for x,y in pairs)}/{len(pairs)} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", action="store_true")
    if parser.parse_args().report:
        report(json.loads(OUT.read_text()))
    else:
        data = [run(t) for t in range(2)]
        report(data)
        OUT.write_text(json.dumps(data, indent=1)+"\n")
