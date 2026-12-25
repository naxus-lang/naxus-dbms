"""Compare published images from cloned input and quantify update leaf work."""
from bisect import bisect_right
from collections import Counter
from filecmp import cmp
import os
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory

from research.storage.update_probe import OUT, EXE, base, continuous, native, client, payload, wire, check, save


def counts(d,run,phase):
    head = (d/"tree.nxb").read_bytes()
    tree = (d/("nodes."+head[4:12].hex())).read_bytes()
    keys,counts = [],[]
    def num(data,start,length):
        return int.from_bytes(data[start:start+length],"big")
    def visit(pos):
        level = num(tree,pos+4,4)
        n = num(tree,pos+8,4)
        offsets = pos+num(tree,pos+12,4)
        for i in range(n):
            at = pos+num(tree,offsets+i*4,4)
            if level:
                visit(num(tree,at+4+num(tree,at,4),8))
            else:
                check(num(tree,at+2,4)==8,"key width")
                keys.append(num(tree,at+6,8))
                counts.append(n)
                break
    visit(num(head,48,8))
    check(keys==sorted(keys) and sum(counts)==(100000 if phase=="base" else 150000),"image")
    touched = multi = scanned = 0
    for _,_,batch in continuous(100000,"update",run+100):
        group = Counter(bisect_right(keys,k)-1 for k in batch)
        check(min(group)>=0,"lower bound")
        touched += len(group)
        for index,k in group.items():
            if k>1:
                multi += 1
                scanned += counts[index]
    return dict(run=run,phase=phase,leaves=len(keys),rows=sum(counts),
                visits=touched,multi=multi,prior_multi_rows=scanned)


def trial(root,run):
    src = root/"base"
    base(src,100000)
    initial = root/"initial"
    initial.mkdir()
    native(initial,"load-reuse",src,root/"load")
    result = [counts(initial,run,"base")]
    env = dict(os.environ,NX_WAL_SERIAL="1")
    for name in EXE:
        copytree(initial,root/name)
    for op in ("insert","update"):
        for name,exe in EXE.items():
            d = root/name
            with client(d,root/"output","wal-elastic",exe,env) as c:
                for _,_,keys in continuous(100000,op,run+100*(op=="update")):
                    (d/"batch").write_bytes(wire(payload(op,keys)[1]))
                    c.request(6 if op=="insert" else 7)
                c.request(9)
        original = root/"original"
        for name in ("prior","new"):
            for path in [original/"tree.nxb",*original.glob("nodes.*")]:
                check(cmp(path,root/name/path.name,shallow=False),(op,name,path))
        if op=="insert":
            result.append(counts(original,run,"inserted"))
    return result


if __name__=="__main__":
    records = []
    for run in range(3,9):
        with TemporaryDirectory() as tmp:
            records.extend(trial(Path(tmp),run))
        print(run,"insert and update images identical",flush=True)
    save(OUT,"state",records)
