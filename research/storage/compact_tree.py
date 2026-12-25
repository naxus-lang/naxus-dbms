"""Repack a private wal-compact tree. Publish only if the exact source is still current."""
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns
import zlib

from benchmarks.workloads.compare import EXE
from benchmarks.workloads.compare_tree_wal import Client, check


def size_of(head):
    return int.from_bytes(head[12:20],"big")


def nodes(d,head):
    return d/("nodes."+head[4:12].hex())


def rebuild(d,stage,exe):
    # The reader owns the directory while draining and streaming. Only pass
    # COPY on its stdout; the replacement tree has an independent identifier.
    with sp.Popen([exe,"wal-compact"],cwd=d,stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE) as src:
        c = Client(src,None)
        c.request(9)
        head = (d/"tree.nxb").read_bytes()
        with sp.Popen([exe,"load-reuse"],cwd=stage,stdin=src.stdout,stdout=sp.DEVNULL,
                      stderr=sp.PIPE) as dst:
            src.stdout.close()
            scan = c.request(3)
            src.stdin.close()
            check(src.wait()==0,"source failed")
            _,err = dst.communicate()
            check(dst.returncode==0 and json.loads(err)["rows"]==scan["rows"],"builder failed")
    new = (stage/"tree.nxb").read_bytes()
    check(len(new)==84 and new[:4]==b"NXH2" and new[4:12]!=head[4:12],"invalid rebuild")
    check(new[56:64]==head[56:64] and size_of(new)==nodes(stage,new).stat().st_size,"size")
    if head[:4]==b"NXH3":
        prefix = b"NXH3"+new[4:28]
        body = new[32:]+head[84:92]
        new = prefix+zlib.crc32(prefix+body).to_bytes(4,"big")+body
    return head,new


def publish(d,stage,head,new,boundary):
    with (stage/"next").open("xb") as f:
        f.write(new)
        f.flush()
        os.fsync(f.fileno())
    directory = os.open(d,os.O_RDONLY|os.O_DIRECTORY)
    try:
        fcntl.flock(directory,fcntl.LOCK_EX|fcntl.LOCK_NB)
        # A writer may have entered after the streaming process exited.
        check((d/"tree.nxb").read_bytes()==head,"source changed")
        for name in ("a","b"):
            check((d/"wal.d"/name).stat().st_size==0,"pending WAL")
        old = nodes(d,head)
        with old.open("rb") as fd:
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            os.link(nodes(stage,new),nodes(d,new))
            os.fsync(directory)
            boundary("linked")
            os.replace(stage/"next",d/"tree.nxb")
            boundary("renamed")
            os.fsync(directory)
            boundary("durable")
            old.unlink()
            os.fsync(directory)
    finally:
        os.close(directory)


def repack(d,exe=EXE,boundary=lambda step:None):
    start = perf_counter_ns()
    check((d/"wal.d").is_dir(),"requires an initialized WAL tree")
    with TemporaryDirectory(dir=d,prefix=".repack-") as tmp:
        stage = Path(tmp)
        head,new = rebuild(d,stage,exe)
        built = perf_counter_ns()
        boundary("built")
        publish(d,stage,head,new,boundary)
    return dict(before=size_of(head)+len(head),after=size_of(new)+len(new),
                build_ns=built-start,total_ns=perf_counter_ns()-start)


if __name__=="__main__":
    print(json.dumps(repack(Path(sys.argv[1]).resolve())))
