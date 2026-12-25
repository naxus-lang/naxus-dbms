"""Attribute PostgreSQL I/O separately from the end-to-end comparison."""
from contextlib import closing

from research.experiments.article_head_bench import OUT, Pg, STATEMENTS, block, cluster, load_pg, require, verify_restart, write
from research.wal.wal_probe import delta, snapshot


def main():
    n, rounds = 100000, 1000
    cluster.CONFIG += """
shared_buffers = '64MB'
log_min_duration_statement = -1
track_io_timing = on
track_wal_io_timing = on
"""
    with cluster.cluster() as db:
        require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                       "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                       "current_setting('shared_buffers')")=="on|on|on|fsync|64MB","PG config")
        load_pg(db,n,True)
        db.sql("CHECKPOINT")
        before = snapshot(db)
        with closing(Pg(db,STATEMENTS)) as client:
            samples, replies = block(client,n,0,rounds)
            require(len(samples)==rounds and len(replies)==2*rounds,"incomplete workload")
        # Backend exit flushes local statistics. The scope is the entire private cluster.
        end = snapshot(db)
        db.sql("CHECKPOINT")
        checkpoint = snapshot(db)
        rows = [dict(phase="workload",commits=4*rounds,**delta(before,end)),
                dict(phase="checkpoint",commits=0,**delta(end,checkpoint))]
        require(rows[0]["wal_syncs"]>0 and rows[1]["checkpoints"]>=1,"missing counters")
        db.ctl("-m","fast","restart")
        verify_restart(db,[],n,2*rounds)
        OUT.mkdir(parents=True,exist_ok=True)
        write(OUT/"pg.csv",rows)
        print(db.sql("SHOW server_version"),rows)


if __name__=="__main__":
    main()
