"""Verify update-only leaf replacement, errors, and cross-version WAL replay."""
import subprocess as sp
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.integration.check_bulk import pack, require
from benchmarks.workloads.compare_tree_wal import client
from research.storage.update_probe import OUT, ROOT


def verify(writer,reader):
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        expected = {i.to_bytes(3,"big"):b"initial" for i in range(1,202)}
        output = d/"result"
        sp.run([writer,"load-reuse"],cwd=d,input=pack(sorted(expected.items())),
               capture_output=True,timeout=10,check=True)
        with client(d,output,"wal-elastic",writer) as c:
            for seq,keys in enumerate(((1,2,3,4,5,6,7,8,9,48,49,201),(1,),range(1,202)),1):
                changes = [(i.to_bytes(3,"big"),bytes([i])*(0,1,11,12,13,512,65536)[i%7])
                           for i in keys]
                (d/"batch").write_bytes(pack(list(reversed(changes))))
                result = c.request(7)
                require(result["seq"]==seq and result["rows"]==len(expected),result)
                expected.update(changes)
        with client(d,output,"wal-elastic",reader) as c:
            require(c.initial["replayed"]==3,"three uncheckpointed batches")
            c.request(9)
            c.request(3)
        require(output.read_bytes()==pack(sorted(expected.items())),"replay content")
        k = min(expected)
        for data,code in [(pack([(k,b"a"),(k,b"b")]),5),
                          (pack([(k,b"x"),(b"missing",b"x")]),11),
                          (pack([(k,b"v")])[:-1],2),(b"",2)]:
            (d/"batch").write_bytes(data)
            p = sp.run([reader,"wal-elastic"],cwd=d,input=bytes([7]),capture_output=True,timeout=10)
            require(p.returncode==code,(code,p.returncode,p.stderr[-120:]))
        with client(d,output,"wal-elastic",reader) as c:
            require(c.initial["seq"]==3 and not c.initial["replayed"],"partial update")
            c.request(3)
        require(output.read_bytes()==pack(sorted(expected.items())),"rejection content")


if __name__=="__main__":
    for profile in ("debug","release"):
        prior,current = OUT/"prior",ROOT/"out"/profile/"kv-bulk"
        verify(prior,current)
        verify(current,prior)
        print(profile,"update replay in both directions, tiny/large payloads and errors OK")
