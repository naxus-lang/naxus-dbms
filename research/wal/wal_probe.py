"""PostgreSQL side of the 50-batch insert diagnosis. Uses a private cluster."""
import argparse
import json
import time

from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare_edits import (BATCH, ROOT, SERIES, SIZES, base, continuous, payload,
                           postgres, verify_all, verify_keys, wire)


# Read counters from a separate connection after each client exits. Collect
# normal WAL writes separately from initialization of new WAL segments.
STATS = """
SELECT row_to_json(s) FROM (
 SELECT
  (SELECT wal_bytes FROM pg_stat_wal) AS wal_bytes,
  (SELECT wal_fpi FROM pg_stat_wal) AS fpi,
  (SELECT num_done FROM pg_stat_checkpointer) AS checkpoints,
  pg_wal_lsn_diff(pg_current_wal_flush_lsn(), '0/0') AS flushed,
  sum(write_bytes) FILTER (WHERE object='wal' AND context='normal') AS wal_write_bytes,
  sum(write_bytes) FILTER (WHERE object='wal' AND context='init') AS wal_init_bytes,
  sum(writes) FILTER (WHERE object='wal' AND context='normal') AS wal_writes,
  sum(fsyncs) FILTER (WHERE object='wal' AND context='normal') AS wal_syncs,
  sum(fsync_time) FILTER (WHERE object='wal' AND context='normal') AS wal_sync_ms,
  sum(write_time) FILTER (WHERE object='wal' AND context='normal') AS wal_write_ms,
  sum(write_bytes) FILTER (WHERE object='relation') AS relation_bytes,
  sum(fsyncs) FILTER (WHERE object='relation') AS relation_syncs,
  sum(fsync_time) FILTER (WHERE object='relation') AS relation_sync_ms
 FROM pg_stat_io
) s
"""


def snapshot(db):
    return json.loads(db.sql(STATS))


def delta(before, after):
    diff = {k: round(after[k]-v, 6) for k,v in before.items()}
    if min(diff.values()) < 0:
        raise ValueError(diff)
    return diff


def trial(db, disk, n, run):
    src, batch, output = [db.root/k for k in ("base", "batch", "result")]
    db.sql("BEGIN; CREATE TABLE kv(k bytea NOT NULL, v bytea NOT NULL); "
           f"COPY kv FROM '{src}' (FORMAT binary); ALTER TABLE kv ADD PRIMARY KEY(k); COMMIT;")
    db.sql("CREATE UNLOGGED TABLE probes(k bytea, hi bytea); ANALYZE kv")
    db.sql("CHECKPOINT")
    samples, changed = [], []
    start = snapshot(db)
    for i, _, keys in continuous(n, "insert", run):
        rows = payload("insert", keys)[1]
        batch.write_bytes(wire(rows))
        before = snapshot(db)
        counters = disk.sample()
        t = time.monotonic_ns()
        m = postgres(db, "insert", batch)
        m["window_ns"] = time.monotonic_ns()-t
        m["disk"] = disk.delta(counters)
        m.update(delta(before, snapshot(db)))
        if m["flushed"] <= 0 or m["ns"] <= 0 or m["ns"] > m["wall_ns"]:
            raise ValueError(m)
        samples.append(dict(seq=i+1, **m))
        verify_keys(db, True, output, keys, rows)
        changed.extend(rows)
    before = snapshot(db)
    checkpoint = db.timed("CHECKPOINT;")
    checkpoint.update(delta(before, snapshot(db)))
    db.ctl("-m", "fast", "restart")
    db.sql(f"COPY (SELECT k,v FROM kv ORDER BY k) TO '{output}' (FORMAT binary)")
    verify_all(src, output, "insert", changed)
    output.unlink()
    db.sql("DROP TABLE kv, probes")
    if len(samples) != SERIES or len(changed) != SERIES*BATCH:
        raise ValueError("incomplete replay")
    return dict(n=n, run=run, engine="pg", verified=n+len(changed), samples=samples,
                interval=delta(start,before), checkpoint=checkpoint)


def measure(smoke):
    from tools.profiling.disk_counters import Disk
    disk = Disk()
    name = "latency-pg" + ("-smoke" if smoke else "") + ".jsonl"
    n = SIZES[0] if smoke else SIZES[-1]
    try:
        with cluster() as db, (ROOT/"out"/name).open("w") as out:
            db.sql("ALTER SYSTEM SET track_io_timing = on")
            db.sql("ALTER SYSTEM SET track_wal_io_timing = on")
            db.ctl("-m", "fast", "restart")
            settings = json.loads(db.sql("SELECT json_object_agg(name,setting) FROM pg_settings "
                "WHERE name IN ('server_version','wal_sync_method','fsync','synchronous_commit',"
                "'full_page_writes','track_io_timing','track_wal_io_timing','autovacuum')"))
            print(settings)
            assert settings["wal_sync_method"]=="fsync" and settings["autovacuum"]=="off"
            assert all(settings[k]=="on" for k in ("fsync","synchronous_commit","full_page_writes",
                                                    "track_io_timing","track_wal_io_timing"))
            print(json.dumps(settings), file=out, flush=True)
            base(db.root/"base", n)
            for run in ((1,) if smoke else (1,2)):
                r = trial(db,disk,n,run)
                print(json.dumps(r), file=out, flush=True)
                print(n, run, "verified", r["verified"], "first", r["samples"][0],
                      "checkpoint", r["checkpoint"], flush=True)
    finally:
        disk.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    measure(parser.parse_args().smoke)
