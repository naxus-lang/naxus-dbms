"""Replay inserts across the two binaries in both directions."""
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess as sp

from tests.integration.check_bulk import pack, require
from benchmarks.workloads.compare_tree_wal import client
from research.storage.ingest_probe import OUT, ROOT


def verify(writer, reader, count):
    with TemporaryDirectory() as folder:
        d = Path(folder)
        output = d/"rows"
        initial = {bytes([k]): b"original" for k in range(10, 210, 10)}
        sp.run([writer,"load-reuse"],cwd=d,input=pack(sorted(initial.items())),check=True,
               capture_output=True,timeout=10)
        # The first and last gaps plus several adjacent keys in one gap.
        keys = [b"\x01", b"\xff", b"\x33", b"\x34", b"\x35", b"\x36",
                b"\x37", b"\x38", b"\x39"][:count]
        changes = [(key,key*(i*16)) for i,key in enumerate(keys)]
        (d/"batch").write_bytes(pack(changes))
        with client(d,output,"wal-elastic",writer) as c:
            require(c.request(6)["seq"]==1,"insert")
        initial.update(changes)
        with client(d,output,"wal-elastic",reader) as c:
            require(c.initial["replayed"]==1,"replay")
            c.request(9)
            c.request(3)
        require(output.read_bytes()==pack(sorted(initial.items())),"replay mismatch")
        # Reject malformed input before publishing even a valid first row.
        for invalid in (b"", pack(changes)[:-1]):
            (d/"batch").write_bytes(invalid)
            p = sp.run([reader,"wal-elastic"],cwd=d,input=bytes([6]),capture_output=True,timeout=10)
            require(p.returncode==2,"malformed input")
        (d/"batch").write_bytes(pack([(b"\x02",b"x"),(keys[-1],b"duplicate")]))
        p = sp.run([reader,"wal-elastic"],cwd=d,input=bytes([6]),capture_output=True,timeout=10)
        require(p.returncode==5,"duplicate")
        with client(d,output,"wal-elastic",reader) as c:
            require(c.initial["seq"]==1,"partial insert")
            c.request(3)
        require(output.read_bytes()==pack(sorted(initial.items())),"partial batch")


if __name__=="__main__":
    for profile in ("debug","release"):
        old,new = OUT/"before",ROOT/"out"/profile/"kv-bulk"
        for count in (1,2,8,9):
            verify(old,new,count)
            verify(new,old,count)
        print(profile,"bidirectional insert WAL replay, duplicates OK")
