"""Differential plans, snapshot isolation and NXA recovery at WAL boundaries."""
import argparse
from pathlib import Path
import os
from random import Random
import shutil
import signal
import struct
import subprocess as sp
import zlib
from tempfile import TemporaryDirectory

from tools.build.build import ROOT, build
from tests.integration.check_articles import Native, row, request, transaction, pack, require, MAX


def check(nx, model):
    queries = [(1,MAX,1,0), (1,MAX,0,83), (1,MAX,2,90), (201,13400,1,0), (201,13400,1,96),
               (1,200,1,0), (1,400,0,77), (300,310,2,0), (MAX,MAX,1,96)]
    for query in queries:
        lo,hi,state,minimum = query
        matches = sorted((r for i,r in model.items() if lo<=i<=hi and
                          (state==2 or r[1][0]==state) and r[1][1]>=minimum),
                         key=lambda r: (-r[1][1],r[0]))
        version, data, log = nx.view(b"".join(request(h,*query) for h in (1,2,0,0)))
        require(data==pack(matches)*4, query)
        plans = [x for x in log if "plan" in x]
        require(plans[0]["bodies"]==len(model), plans)
        for info in plans[1:]:
            require(info["bodies"] == len(matches), info)
        if state == 1:
            require(plans[2]["plan"] == "public", plans)
    require(nx.view(b"\x03")[1] == pack(model[i] for i in sorted(model)), "raw scan")
    return version


def verify(nx):
    # Dense first leaves, long runs of drafts,
    # sparse public leaves, and a top branch with several children.
    model = {i:row(i, int(i<=400 or i%1000==0), i%97, 0, bytes(i%17))
             for i in range(2,20001,2)}
    nx.run("article-load", pack(model.values()))
    v = check(nx,model)
    nx.run("tx-apply",transaction(v,(7,[row(2,0,0)])),2)
    nx.run("wal-elastic",b"",2)
    nx.run("tx-commit",transaction(v,(7,[row(2,0,0)])),2)
    _, raw, events = nx.view(request(0,4001,4999)*2)
    require(raw == pack([])*2 and events[-1]["hits"]>0 and events[-2]["bodies"]==0,events)
    indexed = next(x for x in events if "plan" in x)
    require(indexed["visited"]==0, indexed)
    add = {i:row(i,1,i%97,0,b"insert") for i in range(1,400,2)}
    add[MAX] = row(MAX,1,96)
    updated = {i:row(i,int(i>400 and i%1000!=0),96,1,b"a"*512)
               for i in (2,400,1000,2000,4010,12002)}
    deleted = [i for i in range(6000,6500,2)]
    tx = transaction(v, (6,list(add.values())),(7,list(updated.values())),
                     (8,[(model[i][0],b"") for i in deleted]))
    nx.run("article-apply",tx)
    model.update(add)
    model.update(updated)
    for i in deleted:
        del model[i]
    v = check(nx,model)
    for i,point in enumerate(("tx-staged","wal-half","wal-sync","wal-written","wal-data",
                              "head","ready","renamed","published","wal-reset")):
        key = 21000+i
        new = row(key,1,96,i,b"abc")
        change = row(3000,i%2,96-i,i,bytes(512))
        remove = 4+i
        tx = transaction(v,(6,[new]),(7,[change]),(8,[(model[remove][0],b"")]))
        p = sp.run([nx.exe,"article-apply"],input=tx,cwd=nx.root,capture_output=True,
                   env=dict(os.environ,NX_BULK_KILL=point),timeout=30)
        require(p.returncode==-signal.SIGKILL,(point,p.stderr[-500:]))
        committed = point not in ("tx-staged","wal-half")
        if committed:
            model[key],model[3000] = new,change
            del model[remove]
        after = check(nx,model)
        require(after==(v[0],v[1]+committed),point)
        v = after
    # Corrupt a directory byte in the root, keeping payloads intact.
    head = (nx.root/"tree.nxb").read_bytes()
    root = struct.unpack_from(">Q",head,32+16)[0]
    with next(nx.root.glob("nodes.*")).open("r+b") as f:
        f.seek(root+32)
        b = f.read(1)
        f.seek(root+32)
        f.write(bytes([b[0]^1]))
    nx.run("tx-view",request(0),2)


def legacy(nx):
    original = row(1,0,3)
    nx.run("article-load-plain", pack([original]))
    v, data, events = nx.view(request(0))
    require(data == pack([]) and events[-2]["plan"]=="scan",events)
    new = row(1,1,96)
    nx.run("article-apply",transaction(v,(7,[new])))
    require(nx.view(request(0))[1] == pack([new]),"old table")
    require((nx.root/"tree.nxb").read_bytes()[:4]==b"NXH3","automatic migration")


def dense(nx):
    data = [row(i,1,96) for i in range(1,129)]
    nx.run("article-load",pack([]))
    v, result, _ = nx.view(request(0))
    require(result==pack([]),"empty")
    nx.run("article-apply",transaction(v,(6,data)))
    v, result, _ = nx.view(request(0))
    require(result==pack(data),"128 public slots")
    nx.run("article-apply",transaction(v,(8,[(k,b"") for k,_ in data])))
    require(nx.view(request(0))[1]==pack([]),"empty again")


def repeated_public_slot(nx):
    records = [row(i, int(i in (2, 5)), 60) for i in range(1, 7)]
    nx.run("article-load", pack(records))
    require(nx.view(request(0))[1] == pack([records[1], records[4]]), "sparse directory")
    head = (nx.root/"tree.nxb").read_bytes()
    length, root = struct.unpack_from(">IQ", head, 32+12)
    path = next(nx.root.glob("nodes.*"))
    source = path.read_bytes()
    block = bytearray(source[root:root+length])
    require(block[38] == 1 and block[64] == 4, "public slots")
    # Repeat a visited slot after a draft. Ignore neither the duplicate nor
    # the ordering violation when the score prevents fetching both values.
    block[64] = block[38]
    block[-4:] = zlib.crc32(block[:-4]).to_bytes(4, "big")
    damaged = source[:root] + block + source[root+length:]
    path.write_bytes(damaged)
    for minimum in (0, 96):
        nx.run("tx-view", request(0, minimum=minimum), 2)
        require(path.read_bytes() == damaged and (nx.root/"tree.nxb").read_bytes() == head,
                "rejected directory changed the tree")


def deltas(nx):
    # One parent with dense, sparse and empty child directories. Exercise
    # slot zero, ties at the maximum, demotions, swaps and body-only edits.
    rng = Random(295)
    model = {i:row(i,int(i<=128 or i%7==0),96) for i in range(1,701)}
    nx.run("article-load",pack(model.values()))
    v = check(nx,model)
    for step in range(20):
        if step < 4:
            ids = list(range(1,129))
            edits = {i:row(i,(1,0,i%2,1-i%2)[step],96 if step<2 else i%97,
                           step+1,b"body") for i in ids}
            ops = [(7,list(edits.values()))]
        else:
            unused = sorted(set(range(1,1001))-model.keys())
            added = rng.sample(unused,24)
            deleted = rng.sample(sorted(model),24)
            changed = rng.sample(sorted(model.keys()-set(deleted)),60)
            edits = {i:row(i,rng.randrange(2),rng.randrange(97),step,bytes(i%13))
                     for i in added+changed}
            ops = [(6,[edits[i] for i in added]),(7,[edits[i] for i in changed]),
                   (8,[(model.pop(i)[0],b"") for i in deleted])]
        nx.run("article-apply",transaction(v,*ops))
        model.update(edits)
        v = check(nx,model)


def cross_replay(writer, reader):
    # Replay a durable, unpublished group using the other implementation.
    with TemporaryDirectory() as tmp:
        nx = Native(Path(tmp))
        nx.exe = writer
        model = {i:row(i,int(i%3==0),i%97) for i in range(2,1201,2)}
        nx.run("article-load",pack(model.values()))
        v = nx.view()[0]
        inserted = {i:row(i,1,96) for i in range(1,400,2)}
        updated = {i:row(i,int(i%3!=0),1,1,b"updated") for i in range(400,700,2)}
        deleted = [(model.pop(i)[0],b"") for i in range(700,1100,4)]
        tx = transaction(v,(6,list(inserted.values())),(7,list(updated.values())),(8,deleted))
        p = sp.run([writer,"article-apply"],input=tx,cwd=tmp,capture_output=True,
                   env=dict(os.environ,NX_BULK_KILL="wal-sync"),timeout=30)
        require(p.returncode==-signal.SIGKILL,p.stderr[-500:])
        nx.exe = reader
        model.update(inserted)
        model.update(updated)
        require(check(nx,model)==(v[0],v[1]+1),"cross-version WAL replay")


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--previous",type=Path,help="saved NXA source before delta updates")
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        shutil.copyfile(ROOT/"naxus.toml", project/"naxus.toml")
        shutil.copytree(ROOT/"src", project/"src")
        build(ROOT/".work/sdk",project=project,faults=True)
        for profile in ("debug","release"):
            with TemporaryDirectory() as db:
                nx = Native(Path(db))
                nx.exe = project/"out"/profile/"kv-bulk"
                verify(nx)
            with TemporaryDirectory() as db:
                nx = Native(Path(db))
                nx.exe = project/"out"/profile/"kv-bulk"
                deltas(nx)
            for test in (legacy,dense,deltas,repeated_public_slot):
                with TemporaryDirectory() as db:
                    test(Native(Path(db),profile))
            print(profile,"plans, split, removal, delta batches, 10 kills, index CRC OK")
        if args.previous:
            old = project/"previous"
            old.mkdir()
            shutil.copyfile(args.previous/"naxus.toml",old/"naxus.toml")
            shutil.copytree(args.previous/"src",old/"src")
            build(ROOT/".work/sdk",project=old,source=args.previous.resolve(),faults=True)
            before,after = (d/"out/release/kv-bulk" for d in (old,project))
            cross_replay(before,after)
            cross_replay(after,before)
            print("release cross-version WAL replay OK in both directions")
