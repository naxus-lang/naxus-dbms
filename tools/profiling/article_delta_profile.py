"""Attribute the slowest 1% to disjoint phases, in a private diagnostic build."""
import argparse
import json
from math import ceil
from pathlib import Path
from statistics import mean
import struct

from benchmarks.workloads.article_index_bench import OPS, ROOT, Session, build_session, pair, require, write
from research.experiments.article_session import full_rebuild
from benchmarks.workloads.article_soak import cluster

OUT = ROOT/"out/article-delta"
PHASES = ("index","read","wal_write","wal_sync","data_write","data_sync",
          "publish_other","reset","head_sync","rename","dir_sync","worker_wait","stage_other","other")
FRAME = struct.Struct("=13Q")


def instrument(root, edit):
    # The single publication worker is joined before the owner reads its
    # timestamps. The record travels with the ACK, after the normal syncs.
    edit("src/platform/common/io.c","static int publish(U limit","static U wal_clock(void);\nstatic U idx_ns, phases[13];\nstatic int publish(U limit")
    edit("src/platform/common/io.c","    if (HEAD_SYNC(h) || close(h)) return 7;",
         "    U a=wal_clock(); if (HEAD_SYNC(h) || close(h)) return 7; phases[8]=wal_clock()-a;")
    edit("src/platform/common/io.c","    before_at = nanos();","    before_at = nanos(); a=wal_clock();")
    edit("src/platform/common/io.c","    renamed_at = nanos();","    phases[9]=wal_clock()-a; renamed_at = nanos(); a=wal_clock();")
    edit("src/platform/common/io.c","    done_at = nanos();","    phases[10]=wal_clock()-a; done_at = nanos();")
    edit("src/engine/wal/tree-wal.h",'    fprintf(stderr,"{\\"cut\\":',
         '''    phases[4]=written-t;
    phases[5]=synced-written;
    phases[6]=published-synced-phases[8]-phases[9]-phases[10];
    phases[7]=end-published;
    fprintf(stderr,"{\\"cut\\":''')
    edit("src/engine/wal/tree-wal.h","    } else if (fflush(stdout)) return 7;",
         "    } else if ((mode==5 && fwrite(&times.fetch,sizeof(U),1,stdout)!=1) || fflush(stdout)) return 7;")
    group="src/engine/transaction/group.h"
    edit(group,"transaction_start = wal_clock();","idx_ns=0; transaction_start = wal_clock();")
    edit(group,"        log_edit(group_crc);",
         "        phases[12]=wal_clock()-transaction_start-idx_ns-times.fetch; log_edit(group_crc); U cut_start=wal_clock();")
    edit(group,"        join_cut();",
         "        join_cut(); phases[11]=wal_clock()-cut_start; for (int i=4;i<=10;i++) phases[11]-=phases[i];")
    edit(group,"fwrite(ack,1,8,stdout)!=8 || fflush(stdout)",
         "fwrite(ack,1,8,stdout)!=8 || fwrite(phases,sizeof phases,1,stdout)!=1 || fflush(stdout)")
    edit(group,"unsigned char ack[8];",'''phases[0]=idx_ns;
        phases[1]=times.fetch;
        phases[2]=times.append;
        phases[3]=times.sync;
        unsigned char ack[8];''')
    seal=next((line.strip().split(") ",1)[1] for line in (root/"src/platform/common/io.c").read_text().splitlines()
               if "article_seal(s,data" in line),None)
    if seal:
        edit("src/platform/common/io.c",seal,"{ U t=wal_clock(); "+seal+" idx_ns+=wal_clock()-t; }")
    else:
        for file,names in [("src/engine/index/index.h",("bk_article_run","bk_article_add")),
                           ("src/engine/update/directory.h",("bk_update_seed","bk_update_patch","bk_update_directory"))]:
            path=root/file
            for name in names:
                text=path.read_text()
                signature=next(line for line in text.splitlines() if line.startswith("void "+name+"("))
                args=signature.split("(")[1].split(")")[0].replace("U ","")
                path.write_text(text.replace(signature,signature.replace("void ","static void inner_"))
                                + f"\n{signature}\n U t=wal_clock(); inner_{name}({args}); idx_ns+=wal_clock()-t;\n}}\n")


class Profile(Session):
    def query(self,lo,hi):
        ns,data=super().query(lo,hi)
        read,=struct.unpack("=Q",self.read(8))
        require(read<=ns,"query read")
        return (ns,0,read,*([0]*11),ns-read),data

    def apply(self,*ops):
        ns=super().apply(*ops)
        parts=FRAME.unpack(self.read(FRAME.size))
        require(ns>=sum(parts), ("overlap",ns,parts))
        return (ns,*parts,ns-sum(parts))


def summarize(n,tag,epoch,series):
    for i,op in enumerate(OPS):
        ordered=sorted(x[i] for x in series)
        limit=ceil(len(ordered)*.99)
        for group,subset in (("all",ordered),("p99",[ordered[limit-1]]),("tail",ordered[limit:])):
            yield dict(rows=n,layout=tag,epoch=epoch,operation=op,group=group,trials=len(subset),
                       **{key+"_us":round(mean(xs)/1000,3)
                          for key,xs in zip(("total",*PHASES),zip(*subset))})


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--previous",type=Path)
    p.add_argument("--sizes",type=int,nargs="+",default=[1000000,10000000])
    p.add_argument("--rounds",type=int,default=5000)
    a=p.parse_args()
    require(a.rounds>=100,"minimum sample")
    OUT.mkdir(exist_ok=True,parents=True)
    def control(root,edit):
        if not a.previous:
            full_rebuild(root,edit)
        instrument(root,edit)
    build_session(a.previous.resolve() if a.previous else ROOT,OUT/"profile-rebuild",control)
    build_session(ROOT,OUT/"profile-delta",instrument)
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    rows=[]
    for n in a.sizes:
        for tag in (("rebuild","delta") if n==1000000 else ("delta","rebuild")):
            exe=OUT/("profile-"+tag)
            paired=pair(n,a.rounds,True,None,session=lambda root,_:Profile(root,exe))
            (OUT/f"profile-{n}-{tag}-{a.rounds}.json").write_text(json.dumps(paired))
            raw=[]
            for i,epoch in enumerate(paired):
                rows.extend(summarize(n,tag,i+1,epoch["nx"]))
                raw.extend(epoch["nx"])
            rows.extend(summarize(n,tag,"all",raw))
            print(n,tag,"profile verified",flush=True)
        write(OUT/f"phases-{a.rounds}.csv",rows)


if __name__=="__main__":
    main()
