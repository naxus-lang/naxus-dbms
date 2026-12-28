"""Partition v5 point reads inside a disposable copy of the server, outside timed runs."""
import argparse
import csv
import os
from pathlib import Path
import shutil
from statistics import median
from tempfile import TemporaryDirectory
from unittest.mock import patch

from benchmarks.workloads.embedded_sql_model import ROUNDS, SAMPLES, WARM, setup
from benchmarks.workloads.server_sql import ADMIN, Database, checked, encode, exchange, fingerprint, frame
from benchmarks.workloads.sql_snapshot import point_block
from benchmarks.workloads import sql_catalog_reads, sql_row_reads, sql_storage_checks
from tools.build import sql


CLOCK = r'''
static uint64_t phase_start, phase_previous, phase_cost[9];
static size_t phase_forks;
static uint64_t phase_clock(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC_RAW,&ts)) _exit(7);
    return (uint64_t)ts.tv_sec*1000000000+ts.tv_nsec;
}
static void phase(int part) {
    uint64_t current=phase_clock();
    phase_cost[part]+=current-phase_previous;
    phase_previous=current;
}
static void phase_begin(void) {
    memset(phase_cost,0,sizeof phase_cost);
    phase_start=phase_previous=phase_clock();
    phase_forks=0;
}
static void phase_report(void) {
    phase(8);
    if (statement!=SELECT_K) return;
    FILE *out=fopen(getenv("NX_PHASE_LOG"),"a");
    if (!out) _exit(7);
    fprintf(out,"%d %zu %llu",tx==ACTIVE,phase_forks,(unsigned long long)(phase_previous-phase_start));
    for (int i=0;i<9;++i) fprintf(out," %llu",(unsigned long long)phase_cost[i]);
    fputc('\n',out);
    if (fclose(out)) _exit(7);
}
'''


def instrument(src,work,sdk,probe=None):
    shutil.copytree(src,work/"src")
    def edit(file,changes):
        path=work/"src/sql"/file
        text=path.read_text()
        for old,new in changes:
            assert text.count(old)==1,(file,old)
            text=text.replace(old,new)
        path.write_text(text)
    edit("session.c",[
        ('#include "storage/bridge.h"',CLOCK+'\n#include "storage/bridge.h"'),
        ('start_statement(sql,inspect,table);','phase_begin(); start_statement(sql,inspect,table);'),
        ('Json *r=finish_statement(&code);','Json *r=finish_statement(&code); phase_report();')])
    reuse=(work/"src/sql/storage/idle-view.h").exists()
    extra=[('int status=view_event(VIEW_RESUME);','phase(1); int status=view_event(VIEW_RESUME); phase(4);')] if reuse else []
    edit("storage/bridge.h",extra+[
        ('if (mode==4 && tx==ACTIVE)', 'phase(0); if (mode==4 && tx==ACTIVE)'),
        ('int pair[2];','phase(1); int pair[2];'),
        ('engine=fork();','phase(2); engine=fork();'),
        ('link_fd=pair[0];','link_fd=pair[0]; phase(3); ++phase_forks;'),
        ('memcpy(version,ready,sizeof ready);','phase(4); memcpy(version,ready,sizeof ready);'),
        ('if (range_at!=range_end) return INTERNAL;',
         'if (lo[0]==0x20) phase(5); if (range_at!=range_end) return INTERNAL;')])
    release="finish_view(code)" if reuse else "reap()"
    end=f"if (tx!=ACTIVE && {release} && !code) code=INTERNAL;"
    edit("statement.h",[(end,"phase(6); "+end+" phase(7);")])
    if probe:
        probe.install(edit)
    with patch.object(sql,"ROOT",work):
        sql.build(sdk,work/"bin")
    return work/"bin/release/naxus-dbms"


def run(exe,root,round_no,probe=None,detail=None):
    trace=root/"read.log"
    db=Database(exe,Path(os.path.relpath(root))/"db")
    db.init()
    keys=[73*i%4096 for i in range(WARM+SAMPLES)]
    dbsize=4096
    with db.serve(NX_PHASE_LOG=str(trace)),db.api(ADMIN) as f:
        for stmt in setup(dbsize):
            checked(exchange(f,encode(stmt)))
        gen=checked(exchange(f,frame(dict(v=5,id="1",op="inspect"))))["generation"]
        baseline=fingerprint(db.path)
        for position,held in enumerate((False,True) if round_no%2 else (True,False),1):
            trace.write_text("")
            point_block(f,held,keys,gen)
            assert fingerprint(db.path)==baseline
            rows=[list(map(int,line.split())) for line in trace.read_text().splitlines()]
            assert len(rows)==len(keys)
            if probe:
                mode="transaction" if held else "autocommit"
                detail.extend(probe.summarize(round_no,mode,[r[12:] for r in rows[WARM:]]))
                rows=[r[:12] for r in rows]
            assert all(tx==held and total==sum(costs) for tx,_,total,*costs in rows)
            cols=list(zip(*rows[WARM:],strict=True))
            yield [round_no,position,"transaction" if held else "autocommit",SAMPLES,
                   sum(r[1] for r in rows[:WARM]),sum(cols[1]),
                   *[median(col)/1000 for col in cols[2:]]]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("--src",type=Path,default=sql.ROOT/"src")
    extra=parser.add_mutually_exclusive_group()
    extra.add_argument("--storage",type=Path,help="additional CSV for parent file checks")
    extra.add_argument("--catalog",type=Path,help="additional CSV for catalog IPC and planning")
    extra.add_argument("--row",type=Path,help="additional CSV for point reads and row evaluation")
    args=parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    with TemporaryDirectory(dir=sql.ROOT/".work") as tmp:
        work=Path(tmp)
        probe=sql_storage_checks if args.storage else sql_catalog_reads if args.catalog else sql_row_reads if args.row else None
        detail=[]
        exe=instrument(args.src,work,args.sdk,probe)
        data=[]
        for i in range(1,ROUNDS+1):
            with TemporaryDirectory(dir=work) as db:
                data.extend(run(exe,Path(db),i,probe,detail))
    if probe:
        with (args.storage or args.catalog or args.row).open("x",encoding="utf-8-sig",newline="") as stream:
            table=csv.writer(stream,lineterminator="\n")
            table.writerow(probe.HEADER)
            table.writerows(detail)
    with args.out.open("x",encoding="utf-8-sig",newline="") as stream:
        table=csv.writer(stream,lineterminator="\n")
        table.writerow(["巡","順","読取単位","標本数","予熱中の起動数","本測定の起動数",
                        "内部合計 µs","文開始から取得前 µs","事前検査 µs","ソケット作成 µs",
                        "forkから親の戻り µs","世代受信待ち µs","カタログと計画 µs",
                        "行取得と評価 µs","終了処理 µs","応答準備 µs"])
        table.writerows(data)
    for mode in ("autocommit","transaction"):
        print(mode,[round(median(col),3) for col in zip(*(r[4:] for r in data if r[2]==mode))])


if __name__=="__main__":
    main()
