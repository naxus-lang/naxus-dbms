"""Isolated v6 reliability check. Never replace a failed timing sample."""
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from benchmarks.workloads.embedded_sql_model import ROUNDS, SAMPLES, SIZES, WARM, rows, setup
from benchmarks.workloads.server_sql import (
    ADMIN, Database, PreviewError, checked, encode, exchange, fingerprint, frame,
    literal, server_order, trial)
from tools.build.sql import ROOT


def check(exe,root,n):
    db=Database(exe,root/"db")
    db.init()
    error=None
    got=0
    with db.serve(),db.api(ADMIN) as f:
        for sql in setup(n):
            checked(exchange(f,encode(sql)))
        inspect=frame(dict(v=5,id="1",op="inspect"))
        source=checked(exchange(f,inspect))["generation"]
        original=fingerprint(db.path)
        for i in range(WARM+SAMPLES):
            k=i*73%n
            packet=frame(dict(v=6,id="1",op="preview",singleTransaction=True,diff=True,
                              details=True,timeoutMs=5000,sql=literal(11,k)+";"+literal(0,k)))
            try:
                r=trial(db,packet,[],source)
            except (OSError,PreviewError) as exc:
                error=str(exc)
                break
            assert r["details"]["changedCells"]==1
            line,=r["details"]["rows"]["items"]
            cell,=line["columns"]
            assert (line["primaryKey"],cell["before"],cell["after"])==(k,k%97,k%97+1)
            assert [rows(x) for x in r["results"]]==[[[k,k%97+1]]]*2
            got+=1
        assert fingerprint(db.path)==original
        assert checked(exchange(f,inspect))["generation"]==source
    with db.serve(),db.api(ADMIN) as f:
        assert checked(exchange(f,inspect))["generation"]==source
        values=[]
        for k in range(0,n,512):
            values.extend(rows(checked(exchange(f,encode(literal(18,k,k+512))))))
        assert sorted(values)==[[k,n-1-k,k%97] for k in range(n)]
    return dict(successes=got,error=error,reopened=True)


def main(before,server):
    versions={"before":before.resolve(strict=True),"server":server.resolve(strict=True)}
    errors=0
    for index in range(ROUNDS):
        for n in (SIZES if index%2==0 else SIZES[::-1]):
            for mode in server_order(index):
                with TemporaryDirectory(dir=ROOT/".work") as tmp:
                    result=check(versions[mode],Path(os.path.relpath(tmp)),n)
                print(json.dumps(dict(round=index+1,rows=n,mode=mode,**result)),flush=True)
                errors+=int(result["error"] is not None)
    return 2 if errors else 0


if __name__=="__main__":
    if not __debug__:
        raise SystemExit("enable assertions")
    sys.exit(main(*map(Path,sys.argv[1:])))
