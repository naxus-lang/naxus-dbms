"""Untimed v5 read diagnosis. Instrument a disposable copy, never the measured server."""
import argparse
import csv
import os
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from unittest.mock import patch

from benchmarks.workloads.embedded_sql_model import SIZES, setup
from benchmarks.workloads.server_sql import ADMIN, Database, checked, encode, exchange, fingerprint, literal
from tools.build import sql


def instrument(src,work,sdk):
    shutil.copytree(src,work/"src")
    codec=work/"src/sql/catalog/codec.h"
    text=codec.read_text()
    # Observe successful decoding and end-of-stream, independent of the plan.
    original="uint64_t sql_row(void) {"
    assert text.count(original)==1
    text=text.replace(original,"static uint64_t observed_row(void) {")
    text+=r'''
uint64_t sql_row(void) {
    static size_t decoded, payload;
    uint64_t result=observed_row();
    if (result==1) {
        ++decoded;
        payload+=key_size+value_size;
    } else {
        const char *path=getenv("NX_ROW_COUNTS");
        if (path) {
            FILE *log=fopen(path,"a");
            if (!log) return INTERNAL;
            fprintf(log,"%zu %zu\n",decoded,payload);
            if (fclose(log)) return INTERNAL;
        }
        decoded=payload=0;
    }
    return result;
}
'''
    codec.write_text(text)
    with patch.object(sql,"ROOT",work):
        sql.build(sdk,work/"bin",faults=True)
    return work/"bin/release/naxus-dbms"


def cases(n):
    low=n//2
    high=low+15
    yield "point",literal(0,low),[[low,low%97]]
    yield "range16",literal(3,low,high),[[k,k%97] for k in range(low,high+1)]
    yield "range_empty",literal(3,n,n+15),[]
    yield "count16",f"select count(*) from items where k>={low} and k<={high}",[["16"]]
    yield "count_all","select count(*) from items",[[str(n)]]


def observe(exe,root,n):
    db=Database(exe,Path(os.path.relpath(root))/"store")
    db.init()
    trace=root/"ranges"
    counter=root/"decoded"
    with db.serve(NX_SQL_TRACE=str(trace),NX_ROW_COUNTS=str(counter)),db.api(ADMIN) as f:
        for stmt in setup(n):
            checked(exchange(f,encode(stmt)))
        baseline=fingerprint(db.path)
        generation=None
        for op,stmt,expected in cases(n):
            trace.write_text("")
            counter.write_text("")
            reply=checked(exchange(f,encode(stmt)))
            assert sorted(reply["rows"])==expected and reply["tx"]=="idle"
            if generation is None:
                generation=reply["generation"]
            assert reply["generation"]==generation
            lo,hi=map(bytes.fromhex,trace.read_text().split())
            assert lo[:5]==hi[:5]==b"\x20\0\0\0\1" and len(lo)==len(hi)==9
            decoded,payload=map(int,counter.read_text().split())
            yield [n,op,stmt,int.from_bytes(lo[5:],"big")-2**31,
                   int.from_bytes(hi[5:],"big")-2**31,decoded,payload,len(expected)]
        assert fingerprint(db.path)==baseline


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("--src",type=Path,default=sql.ROOT/"src")
    args=parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    with TemporaryDirectory(dir=sql.ROOT/".work") as tmp:
        work=Path(tmp)
        exe=instrument(args.src,work,args.sdk)
        data=[]
        for n in SIZES:
            with TemporaryDirectory(dir=work) as root:
                data.extend(observe(exe,Path(root),n))
    with args.out.open("x",encoding="utf-8-sig",newline="") as stream:
        table=csv.writer(stream,lineterminator="\n")
        table.writerow(["初期行数","操作","SQL","要求した下限","要求した上限","復号行数",
                        "復号したキーと値の合計バイト","応答行数"])
        table.writerows(data)


if __name__=="__main__":
    main()
