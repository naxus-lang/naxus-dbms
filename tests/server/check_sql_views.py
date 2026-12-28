"""A parked v5 reader owns no pin. It must revalidate before the next statement."""
import fcntl
import os
from pathlib import Path
import signal
import socket
import sys
import time
import zlib
from tempfile import TemporaryDirectory

from tests.recovery.sql_transactions import frame
from tests.server.check_sql import receive
from tests.server.check_sql_preview import request, check
from tests.server.check_sql_queries import query
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, Database, published, request as statement, send, wait_for
from tools.build.sql import build

LOOK = "select v from items where k=1"
CHANGE = "update items set v=v+1 where k=1"


def invalid_files(api, data, root):
    expected = query(api,LOOK)
    head = data/"tree.nxb"
    backup = root/"original"
    for path in (head,next(data.glob("nodes.*")),data/"wal.d",data/"wal.d/a",data/"wal.d/b"):
        mode = path.stat().st_mode & 0o777
        path.chmod(mode | 0o044)
        try:
            query(api,LOOK,"INTERNAL_ERROR")
        finally:
            path.chmod(mode)
        assert query(api,LOOK)==expected

        path.rename(backup)
        try:
            path.symlink_to(backup)
            query(api,LOOK,"INTERNAL_ERROR")
        finally:
            if path.is_symlink():
                path.unlink()
            backup.rename(path)
        assert query(api,LOOK)==expected

        if path.is_file():
            os.link(path,backup)
            try:
                query(api,LOOK,"INTERNAL_ERROR")
            finally:
                backup.unlink()
            assert query(api,LOOK)==expected

    original = head.read_bytes()
    for bad in (b"FAIL"+original[4:],original[:4]+bytes([original[4]^1])+original[5:],original[:11]):
        head.write_bytes(bad)
        try:
            query(api,LOOK,"INTERNAL_ERROR")
            assert head.read_bytes()==bad
        finally:
            head.write_bytes(original)
        assert query(api,LOOK)==expected


def catalog_changes(a,b):
    query(b,"create table other (k integer primary key,v integer)")
    query(b,"insert into other values (1,27)")
    for _ in range(3):
        assert query(a,"select t.v,o.v from items t join other o on t.k=o.k")["rows"]==[[4,27]]
        assert query(a,"select v from other where k=1")["rows"]==[[27]]
        assert query(a,LOOK)["rows"]==[[4]]
    # A new object and then a different table with the same name must
    # invalidate all saved replies, including the name-to-id mapping.
    for ddl in ("create index by_value on other(v)","drop index by_value"):
        generation=query(b,ddl)["generation"]
        for _ in range(2):
            result=query(a,"select k from other where v=27")
            assert result["generation"]==generation and result["rows"]==[[1]]
    query(b,"drop table other")
    query(b,"create table other (cost integer,k integer primary key)")
    query(b,"insert into other values (91,1)")
    for _ in range(2):
        assert query(a,"select cost from other where k=1")["rows"]==[[91]]
    query(a,"select v from other where k=1","UNKNOWN_COLUMN")
    query(b,"drop table other")
    assert query(a,LOOK)["rows"]==[[4]]


def combined(db,root):
    db.init()
    events,workers,ranges=(root/name for name in ("resume","workers","ranges"))
    empty="select count(*),sum(v) from items where k>2147483647"
    with db.serve(NX_SQL_RESUME_TRACE=str(events),NX_SQL_VIEW_TRACE=str(workers),
                  NX_SQL_TRACE=str(ranges)),db.api() as a,db.api(ADMIN) as b:
        query(b,"create table items(k integer primary key,v integer)")
        query(b,"insert into items values(1,3)")
        original=contents(db.path)
        first=query(a,LOOK)
        assert query(a,LOOK)==first
        assert query(a,"select v from items where k=2")["rows"]==[]
        assert query(a,empty)["rows"]==[["0",None]]
        assert events.read_text().splitlines()==["range current","range current","check current"]
        assert contents(db.path)==original

        # Force publication between constructing the range and pinning it.
        worker=int(workers.read_text().splitlines()[-1])
        offset=ranges.stat().st_size
        os.kill(worker,signal.SIGSTOP)
        try:
            a.write(frame(statement(LOOK,5)))
            a.flush()
            wait_for(lambda: ranges.stat().st_size>offset)
            generation=query(b,CHANGE)["generation"]
            published(db,generation)
            updated=contents(db.path)
        finally:
            os.kill(worker,signal.SIGCONT)
        result=receive(a)
        assert result["ok"] and result["generation"]==generation and result["rows"]==[[4]]
        assert events.read_text().splitlines()[-1]=="range stale"
        assert contents(db.path)==updated

        generation=query(b,CHANGE)["generation"]
        published(db,generation)
        result=query(a,empty)
        assert result["rows"]==[["0",None]] and result["generation"]==generation
        assert events.read_text().splitlines()[-1]=="check stale"
        generation=query(b,"alter table items rename column v to price")["generation"]
        result=query(a,"select price from items where k=1")
        assert result["rows"]==[[5]] and result["generation"]==generation
        assert events.read_text().splitlines()[-2:]==["check stale","check stale"]
        generation=query(b,"alter table items rename column price to v")["generation"]
        restored=contents(db.path)
        query(a,"select price from items where k=1","UNKNOWN_COLUMN")
        assert events.read_text().splitlines()[-1]=="range stale"
        before=query(a,LOOK)
        assert before["rows"]==[[5]] and contents(db.path)==restored
        assert before["generation"]==generation and before["tx"]=="idle"

        # Projection fails after reading the row but before consuming the
        # terminal marker. The engine must be reaped before the error reply.
        releases=workers.read_text().splitlines()
        worker=int(releases[-1])
        resumes=events.read_text().splitlines()
        scans=ranges.read_text().splitlines()
        error=query(a,"select v, 1 / (v - 5) from items where k=1","DIVISION_BY_ZERO")
        assert error["tx"]=="idle" and contents(db.path)==restored
        assert events.read_text().splitlines()==resumes+["range current"]
        assert ranges.read_text().splitlines()==scans+[scans[-1]]
        assert workers.read_text().splitlines()==releases+[str(worker)]
        try:
            os.kill(worker,0)
        except ProcessLookupError:
            pass
        else:
            raise AssertionError(("reader still present after projection error",worker))

        # Keep the authenticated connection. A new reader sees the exact
        # same generation and can itself be parked and resumed.
        assert query(a,LOOK)==before
        replacement=int(workers.read_text().splitlines()[-1])
        assert replacement!=worker
        assert query(a,LOOK)==before
        assert workers.read_text().splitlines()==releases+[str(worker)]+[str(replacement)]*2
        assert events.read_text().splitlines()==resumes+["range current"]*2
        assert contents(db.path)==restored


def leaf_reuse(db,root):
    db.init()
    trace=root/"leaf.trace"
    total="select count(*),sum(v) from items"
    count=768
    values=[k*7-3100 for k in range(count)]
    with db.serve(NX_SQL_LEAF_TRACE=str(trace)),db.api() as reader,db.api(ADMIN) as writer:
        query(writer,"create table items(k integer primary key,v integer)")
        for start in range(0,count,128):
            insert=",".join(f"({k},{values[k]})" for k in range(start,start+128))
            generation=query(writer,"insert into items values "+insert)["generation"]
        published(db,generation)
        original=contents(db.path)
        first=query(reader,total)
        assert first["rows"]==[[str(count),str(sum(values))]] and first["generation"]==generation
        assert not trace.exists()
        assert query(reader,total)==first
        hits=[list(map(int,line.split())) for line in trace.read_text().splitlines()]
        assert len(hits)>=2 and all(s==int(generation["seq"]) and 0<n<=4096 for s,_,n,_ in hits)
        # The first leaf also contains catalog entries. The saved COPY
        # suffix has one 9-byte key, a 7-byte row and 10 framing bytes per item.
        _,pos,size,begin=hits[0]
        assert begin>0 and size%26==0 and size//26>3
        last=size//26-1
        def check_first(lo,hi,hit,end=None):
            lines=len(trace.read_text().splitlines())
            r=query(reader,f"select k,v from items where k>={lo} and k<={hi}")
            assert r["generation"]==generation
            assert r["rows"]==[[k,values[k]] for k in range(lo,hi+1)]
            logged=trace.read_text().splitlines()[lines:]
            want=[f"{generation['seq']} {pos} {((last if end is None else end)-lo+1)*26} {begin+lo}"] if hit else []
            assert logged==want,(lo,hi,logged,want)
        check_first(0,last,True)
        check_first(1,last,False)
        check_first(1,last-1,False)
        check_first(1,last-1,True,last-1)
        check_first(1,last,True,last-1)
        check_first(1,last,True)
        check_first(0,last,True)
        check_first(2,last-1,False)
        check_first(2,last,True,last-1)
        check_first(2,last,True)
        # End partway into the next leaf. A wider interval must read
        # the previously excluded key, even when it equals the new bound.
        _,tail,extent,offset=hits[1]
        assert offset==0 and extent//26>6
        def check_tail(n,hit,prefix=None):
            start=last+1
            lines=len(trace.read_text().splitlines())
            r=query(reader,f"select k,v from items where k>={start} and k<={last+n}")
            assert r["generation"]==generation
            assert r["rows"]==[[k,values[k]] for k in range(start,start+n)]
            logged=trace.read_text().splitlines()[lines:]
            want=[f"{generation['seq']} {tail} {(prefix or n)*26} 0"] if hit else []
            assert logged==want,(n,logged,want)
        check_tail(3,False)
        check_tail(3,True)
        check_tail(2,False)
        check_tail(2,True)
        check_tail(3,True,2)
        check_tail(1,False)
        check_tail(3,True)  # Equal bounds use the point path.
        check_tail(extent//26,True,3)
        check_tail(extent//26,True)
        # This whole page is cached. Moving the lower bound just beyond
        # the separator must exclude the first entry even on a cache hit.
        lo,hi=last+2,last+extent//26
        for hit in (False,True):
            lines=len(trace.read_text().splitlines())
            reply=query(reader,f"select k,v from items where k>={lo} and k<={hi}")
            assert reply["generation"]==generation
            assert reply["rows"]==[[k,values[k]] for k in range(lo,hi+1)]
            logged=trace.read_text().splitlines()[lines:]
            want=[f"{generation['seq']} {tail} {extent-26} 1"] if hit else []
            assert logged==want,(logged,want)
        check_tail(extent//26,True)
        mark=trace.stat().st_size
        assert query(reader,"select k from items where k<=2")["rows"]==[[0],[1],[2]]
        assert trace.stat().st_size==mark
        # Vary both bounds and the projection across several leaves.
        for lo,hi in [(0,5),(0,127),(4,129),(120,515),(128,511),(256,256),(700,900),(799,901)]:
            result=query(reader,f"select v,k from items where k>={lo} and k<={hi}")
            assert result["generation"]==generation
            assert result["rows"]==[[values[i],i] for i in range(lo,min(count,hi+1))]
        assert query(reader,"select count(v) from items where v<0")["rows"]==[[str(sum(v<0 for v in values))]]
        assert contents(db.path)==original
        generation=query(writer,"update items set v=99 where k=315")["generation"]
        published(db,generation)
        values[315]=99
        after=contents(db.path)
        old=trace.stat().st_size
        updated=query(reader,total)
        assert updated["generation"]==generation and updated["rows"]==[[str(count),str(sum(values))]]
        assert trace.stat().st_size==old
        assert query(reader,total)==updated and trace.stat().st_size>old
        old=trace.stat().st_size
        query(reader,"begin")
        assert query(reader,total)["rows"]==updated["rows"]
        assert query(reader,total)["rows"]==updated["rows"]
        query(reader,"rollback")
        assert trace.stat().st_size==old and contents(db.path)==after
    with db.serve(NX_SQL_LEAF_TRACE=str(trace),NX_INDEX_MIB="0"),db.api() as reader:
        assert query(reader,total)==updated and query(reader,total)==updated
        assert trace.stat().st_size==old
    data=db.path/"data"
    with db.serve(NX_SQL_LEAF_TRACE=str(trace),NX_BULK_KILL="wal-sync"),db.api() as reader:
        assert query(reader,total)==updated and query(reader,total)==updated
        assert trace.stat().st_size>old
        head=(data/"tree.nxb").stat().st_ino
        old=trace.stat().st_size
        write=db.cli("update items set v=v+1 where k=315",ADMIN,2)
        assert write["error"]["code"]=="OUTCOME_UNKNOWN"
        assert head==(data/"tree.nxb").stat().st_ino
        assert any(f.stat().st_size for f in (data/"wal.d").iterdir())
        values[315]+=1
        recovered=query(reader,total)
        assert recovered["rows"]==[[str(count),str(sum(values))]]
        assert int(recovered["generation"]["seq"])==int(generation["seq"])+1
        assert trace.stat().st_size==old
        assert query(reader,total)==recovered and trace.stat().st_size>old
    with db.serve(NX_SQL_LEAF_TRACE=str(trace)),db.api() as reader:
        old=trace.stat().st_size
        assert query(reader,total)==recovered and query(reader,total)==recovered
        assert trace.stat().st_size>old
        # Only the detached value changes. A parked reader must notice
        # the changed file and validate the original CRC on the next pin.
        path=next(data.glob("nodes.*"))
        record=b"\x01\x01\x00"+(2**31+values[320]).to_bytes(4,"big")
        record+=zlib.crc32(record).to_bytes(4,"big")
        image=path.read_bytes()
        assert image.count(record)==1
        offset=image.index(record)+len(record)-1
        with path.open("r+b",buffering=0) as f:
            try:
                f.seek(offset)
                assert f.write(bytes([record[-1]^1]))==1
                stat=path.stat()
                os.utime(path,ns=(stat.st_atime_ns,stat.st_mtime_ns-1000000000))
                damaged=contents(db.path)
                query(reader,total,"INTERNAL_ERROR")
                assert contents(db.path)==damaged
            finally:
                f.seek(offset)
                assert f.write(record[-1:])==1
        assert query(reader,total)==recovered


def pipelined_update(db):
    db.init()
    with db.serve(), db.api(ADMIN) as a:
        query(a,"create table items(k integer primary key,v integer)")
        before=query(a,"insert into items values(1,3)")["generation"]
        for pad,expected in ((0,4),(550,5)):
            with socket.socket(socket.AF_UNIX) as peer:
                peer.settimeout(10)
                peer.connect(str(db.endpoint))
                peer.sendall(ADMIN)
                with peer.makefile("rb") as f:
                    assert receive(f)["ok"]
                    peer.sendall(frame(statement(LOOK,5)))
                    assert receive(f)["generation"]==before
                    second=dict(statement(LOOK+" "*pad,5),id="2")
                    peer.sendall(frame(statement(CHANGE,5))+frame(second))
                    peer.shutdown(socket.SHUT_WR)
                    first=receive(f)
                    assert first["ok"] and first["outcome"]=="committed" and first["before"]==before
                    before=first["generation"]
                    follow=receive(f)
                    assert follow["id"]=="2"
                    if follow["ok"]:
                        assert follow["rows"]==[[expected]] and follow["generation"]==before
                    else:
                        assert follow["error"]["code"]=="CANCELLED"
            latest=query(a,LOOK)
            assert latest["generation"]==before and latest["rows"]==[[expected]]


def read_ahead(db, root):
    db.init()
    events,workers,ranges=(root/name for name in ("ahead-resumes","ahead-releases","ahead-requests"))
    total="select count(*),sum(v) from items"
    with db.serve(NX_SQL_RESUME_TRACE=str(events), NX_SQL_VIEW_TRACE=str(workers),
                  NX_SQL_TRACE=str(ranges)), db.api() as a, db.api(ADMIN) as b:
        query(b,"create table items(k integer primary key,v integer)")
        initial=query(b,"insert into items values(1,3),(2,4)")["generation"]
        published(db,initial)
        original=contents(db.path)
        for i in range(1,5):
            reply=send(a,dict(statement(total,5),id=str(i)))
            assert reply["ok"] and reply["id"]==str(i) and reply["generation"]==initial
            assert reply["rows"]==[["2","7"]]
        assert contents(db.path)==original
        assert events.read_text().splitlines()==["range current"]*3

        # The same text and bounds do not authorize using an earlier snapshot.
        worker=int(workers.read_text().splitlines()[-1])
        offset=ranges.stat().st_size
        os.kill(worker,signal.SIGSTOP)
        try:
            a.write(frame(dict(statement(total,5),id="5")))
            a.flush()
            wait_for(lambda: ranges.stat().st_size>offset)
            generation=query(b,CHANGE)["generation"]
            published(db,generation)
            updated=contents(db.path)
        finally:
            os.kill(worker,signal.SIGCONT)
        reply=receive(a)
        assert reply["ok"] and reply["id"]=="5" and reply["generation"]==generation
        assert reply["rows"]==[["2","8"]] and contents(db.path)==updated
        assert events.read_text().splitlines()[-1]=="range stale"
        for _ in range(2):
            assert query(a,total)==dict(reply,id="1")
        generation=query(b,"alter table items rename column v to price")["generation"]
        published(db,generation)
        renamed=contents(db.path)
        err=query(a,total,"UNKNOWN_COLUMN")
        assert "generation" not in err and events.read_text().splitlines()[-1]=="range stale"
        assert query(a,"select sum(price) from items")["rows"]==[["8"]]
        assert contents(db.path)==renamed


def changing_bounds(db, root):
    db.init()
    trace=root/"early-bounds"
    releases=root/"early-release"
    base="select k,v from items where k>={} and k<={}"
    with db.serve(NX_SQL_AHEAD_TRACE=str(trace),NX_SQL_VIEW_TRACE=str(releases)), db.api() as a, db.api(ADMIN) as b:
        query(b,"create table items(k integer primary key,v integer)")
        initial=query(b,"insert into items values(-1,3),(1,5),(10,6),(100,7)")["generation"]
        published(db,initial)
        original=contents(db.path)
        def check(lo,hi,expect):
            r=query(a,base.format(lo,hi))
            assert r["rows"]==expect and r["generation"]==initial
        def calls():
            if not trace.exists():return []
            return [tuple(int(x)-2**31 for x in line.split()) for line in trace.read_text().splitlines()]
        check(1,10,[[1,5],[10,6]])
        check(2,11,[[10,6]])
        seen=calls()
        check(10,100,[[10,6],[100,7]])
        check("00001","09",[[1,5]])
        check(0,2147483647,[[1,5],[10,6],[100,7]])
        check(100,100,[[100,7]])
        check(11,10,[])
        assert calls()==seen+[(10,100),(1,9),(0,2147483647),(100,100)]
        # Other numbers, even if equal to a bound, are part of the text.
        extra="select 10,v from items where k>=10 and k<=100 /* 10 */"
        query(a,extra)
        prev=calls()
        assert query(a,extra.replace("select 10","select 11"))["rows"]==[[11,6],[11,7]]
        assert query(a,extra)["rows"]==[[10,6],[10,7]]
        assert query(a,extra.replace("/* 10 */","/* 11 */"))["rows"]==[[10,6],[10,7]]
        assert calls()==prev
        check("- /* zero */ 0",10,[[1,5],[10,6]])
        check("- /* zero */ 1",10,[[-1,3],[1,5],[10,6]])
        check(1,10,[[1,5],[10,6]])
        query(a,base.format(1,2147483648),"NUMERIC_OUT_OF_RANGE")
        assert calls()==prev and contents(db.path)==original
        point="select k,v from items where k={}"
        for i in (10,100):query(a,point.format(i))
        prev=calls()
        assert query(a,point.format("00001"))["rows"]==[[1,5]]
        assert query(a,point.format(999))["rows"]==[]
        assert query(a,point.format(10))["rows"]==[[10,6]]
        assert calls()==prev+[(1,1),(999,999),(10,10)]
        reverse="select k,v from items where {}=k"
        query(a,reverse.format(10))
        prev=calls()
        assert query(a,reverse.format("0001"))["rows"]==[[1,5]]
        assert calls()==prev+[(1,1)]
        empty="select count(*),sum(v) from items where k=999"
        assert query(a,empty)["rows"]==[["0",None]]
        assert query(a,empty+" having count(*)>0")["rows"]==[]
        query(a,"select k,1/(v-6) from items where k=10","DIVISION_BY_ZERO")
        assert query(a,point.format(100))["rows"]==[[100,7]]
        prev=calls()
        assert query(a,point.format(10)+" and v=5")["rows"]==[]
        assert query(a,point.format(10)+" and v=6")["rows"]==[[10,6]]
        assert query(a,point.format("-0"))["rows"]==[]
        assert query(a,point.format("-1"))["rows"]==[[-1,3]]
        assert calls()==prev
        for i in (0,1):
            check(i,11,[[1,5],[10,6]])
        worker=int(releases.read_text().splitlines()[-1])
        prev=calls()
        os.kill(worker,signal.SIGSTOP)
        try:
            a.write(frame(dict(statement(base.format(0,9),5),id="changed")))
            a.flush()
            wait_for(lambda: calls()==prev+[(0,9)])
            gen=query(b,CHANGE)["generation"]
            published(db,gen)
            after=contents(db.path)
        finally:
            os.kill(worker,signal.SIGCONT)
        r=receive(a)
        assert r["ok"] and r["id"]=="changed" and r["generation"]==gen and r["rows"]==[[1,6]]
        assert contents(db.path)==after and calls()==prev+[(0,9)]
        for i in (0,1):assert query(a,base.format(i,11))["rows"]==[[1,6],[10,6]]
        prev=calls()
        published(db,query(b,"alter table items rename column v to price")["generation"])
        renamed=contents(db.path)
        err=query(a,base.format(2,100),"UNKNOWN_COLUMN")
        assert "generation" not in err and calls()==prev+[(2,100)]
        assert query(a,base.replace("k,v","k,price").format(1,10))["rows"]==[[1,6],[10,6]]
        assert contents(db.path)==renamed
        point=point.replace("k,v","k,price")
        for i in (10,100):query(a,point.format(i))
        prev=calls()
        worker=int(releases.read_text().splitlines()[-1])
        os.kill(worker,signal.SIGSTOP)
        try:
            a.write(frame(dict(statement(point.format(1),5),id="point")))
            a.flush()
            wait_for(lambda: calls()==prev+[(1,1)])
            gen=query(b,"update items set price=price+1 where k=1")["generation"]
            published(db,gen)
            after=contents(db.path)
        finally:
            os.kill(worker,signal.SIGCONT)
        r=receive(a)
        assert r["ok"] and r["id"]=="point" and r["generation"]==gen and r["rows"]==[[1,7]]
        assert calls()==prev+[(1,1)] and contents(db.path)==after
        for i in (1,10):query(a,point.format(i))
        prev=calls()
        published(db,query(b,"alter table items rename column price to cost")["generation"])
        renamed=contents(db.path)
        err=query(a,point.format(100),"UNKNOWN_COLUMN")
        assert "generation" not in err and calls()==prev+[(100,100)]
        assert query(a,point.replace("k,price","k,cost").format(1))["rows"]==[[1,7]]
        assert contents(db.path)==renamed


def final_range(db, root):
    db.init()
    events, workers, ranges = (root/name for name in ("range-resumes", "range-releases", "range-requests"))
    span="select k,v from items where k>=1 and k<=16"
    expected=[[k,100+k] for k in range(1,17)]
    with db.serve(NX_SQL_RESUME_TRACE=str(events), NX_SQL_VIEW_TRACE=str(workers),
                  NX_SQL_TRACE=str(ranges)), db.api(ADMIN) as a, db.api(ADMIN) as b:
        query(b,"create table items(k integer primary key,v integer)")
        result=query(b,"insert into items values "+",".join(f"({k},{v})" for k,v in expected))
        published(db,result["generation"])
        initial=contents(db.path)
        first=query(a,span)
        assert first["rows"]==expected and first["generation"]==result["generation"]
        worker=int(workers.read_text().splitlines()[-1])
        assert query(a,span)==first
        assert query(a,"select k from items where k>20 and k<40")["rows"]==[]
        assert query(a,"select k from items where k>=8 and k<=8")["rows"]==[[8]]
        assert workers.read_text().splitlines()==[str(worker)]*4
        assert events.read_text().splitlines()==["range current"]*3
        assert contents(db.path)==initial

        # Pause after the unpin and before the final acknowledgement. While
        # the old request is outstanding a separate writer can publish.
        saved=root/"reader-log"
        workers.rename(saved)
        os.mkfifo(workers,0o600)
        previous=events.stat().st_size
        gate=None
        try:
            a.write(frame(statement(span,5)))
            a.flush()
            wait_for(lambda: events.stat().st_size>previous)
            assert events.read_text().splitlines()[-1]=="range current"
            changed=query(b,CHANGE)["generation"]
            published(db,changed)
            updated=contents(db.path)
            # The gated reader must already have dropped its shared lock.
            with next((db.path/"data").glob("nodes.*")).open("rb") as fd:
                def unlocked():
                    try:
                        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
                    except BlockingIOError:
                        return False
                    fcntl.flock(fd,fcntl.LOCK_UN)
                    return True
                wait_for(unlocked)
            gate=os.open(workers,os.O_RDONLY|os.O_NONBLOCK)
            assert receive(a)==first
            assert os.read(gate,64)==f"{worker}\n".encode()
        finally:
            if gate is None:
                gate=os.open(workers,os.O_RDONLY|os.O_NONBLOCK)
            saved.replace(workers)
            os.close(gate)
        expected[0][1]+=1
        current=query(a,span)
        assert current["rows"]==expected and current["generation"]==changed
        assert events.read_text().splitlines()[-1]=="range stale"
        assert query(a,span)==current and contents(db.path)==updated

        # Fail after one, several or all rows, before the marker is consumed.
        # Reap the failed worker and retain the authenticated connection.
        for k in (1,8,16):
            old=int(workers.read_text().splitlines()[-1])
            scans=len(ranges.read_text().splitlines())
            releases=workers.read_text().splitlines()
            err=query(a,f"select 1/(k-{k}) from items where k>=1 and k<=16","DIVISION_BY_ZERO")
            assert err["tx"]=="idle" and "generation" not in err
            assert len(ranges.read_text().splitlines())==scans+1
            assert workers.read_text().splitlines()==releases+[str(old)]
            try:
                os.kill(old,0)
            except ProcessLookupError:
                pass
            else:
                raise AssertionError(("failed range reader still present",old))
            assert query(a,span)==current
            assert query(a,LOOK)["rows"]==[[102]]
            assert contents(db.path)==updated

        # A single full-range scan may end with the same marker. It must
        # still consume all rows when WHERE filters everything out.
        total="select count(*),sum(v) from items"
        for _ in range(2):
            result=query(a,total)
            assert result["generation"]==changed and result["rows"]==[["16","1737"]]
            assert query(a,"select k from items where v=0")["rows"]==[]
        assert query(a,"select 1/(k-8) from items","DIVISION_BY_ZERO")["tx"]=="idle"
        assert query(a,total)==result and contents(db.path)==updated

        # Explicit transactions retain their own snapshot and private changes.
        query(a,"begin")
        query(a,CHANGE)
        pending=query(a,span)
        assert pending["tx"]=="active" and pending["generation"]==changed
        assert pending["rows"]==[[1,103],*expected[1:]]
        query(a,"rollback")
        assert query(a,span)==current and contents(db.path)==updated

        # Enter a preview from a parked reader. Private changes and errors
        # must not alter either the source generation or its stored bytes.
        trial=check(send(a,request(CHANGE+";"+span,singleTransaction=True)),None)
        assert trial["sourceGeneration"]==changed
        assert trial["results"][2]["rows"]==pending["rows"]
        assert a.read(1)==b""
        assert query(b,span)==current and contents(db.path)==updated
        failure="select 1/(k-8) from items where k>=1 and k<=16"
        with db.api(ADMIN) as preview:
            assert query(preview,span)==current
            check(send(preview,request(CHANGE+";"+failure,singleTransaction=True)),"DIVISION_BY_ZERO")
            assert preview.read(1)==b""
        assert query(b,span)==current and contents(db.path)==updated


def fixed_join(db, root):
    db.init()
    trace=root/"chain-ahead"
    left="select a.k,b.v from firstrow a left join partners b on a.x=b.k where a.k={}"
    same="select a.k,b.v from firstrow a join firstrow b on b.k=a.k where a.k={}"
    fail=left.replace(" where"," and 1/(b.v-7)>1 where")
    with db.serve(NX_SQL_AHEAD_TRACE=str(trace)),db.api() as a,db.api(ADMIN) as b:
        query(b,"create table firstrow(v integer not null,k integer primary key,x integer not null)")
        query(b,"create table partners(k integer primary key,v integer)")
        query(b,"insert into firstrow values(11,1,-2),(12,2,9),(14,4,8)")
        gen=query(b,"insert into partners values(-2,7),(8,null)")["generation"]
        published(db,gen)
        original=contents(db.path)
        for _ in range(3):
            first=query(a,left.format(1))
            assert first["rows"]==[[1,7]] and first["generation"]==gen
        prev=trace.read_text().splitlines()
        for value,expect in ((2,[[2,None]]),(3,[]),(4,[[4,None]]),(1,[[1,7]])):
            r=query(a,left.format(value))
            assert r["rows"]==expect and r["generation"]==gen
        assert trace.read_text().splitlines()==prev+[f"{2**31+i} {2**31+i}" for i in (2,3,4,1)]
        for _ in range(2):
            assert query(a,same.format(2))["rows"]==[[2,12]]
        assert query(a,fail.format(2))["rows"]==[[2,None]]
        err=query(a,fail.format(1),"DIVISION_BY_ZERO")
        assert "rows" not in err and "generation" not in err
        assert query(a,left.format(1))==first
        assert query(a,"select k from firstrow where k in (select a.k from firstrow a "
                       "join partners b on a.x=b.k where a.k=1)")["rows"]==[[1]]
        assert contents(db.path)==original
    # Stop after the outer COPY and before the worker uses the four bytes.
    gate=root/"chain-gate"
    with db.serve(NX_SQL_FOLLOW_GATE=str(gate)),db.api() as a,db.api(ADMIN) as b:
        first=query(a,left.format(1))
        a.write(frame(statement(left.format(1),5)))
        a.flush()
        wait_for(gate.exists)
        try:
            gen=query(b,"update partners set v=9 where k=-2")["generation"]
        finally:
            gate.unlink()
        assert receive(a)==first
        published(db,gen)
        after=contents(db.path)
        current=query(a,left.format(1))
        assert current["generation"]==gen and current["rows"]==[[1,9]]
        assert contents(db.path)==after and not gate.exists()


def changing_join(db, root):
    db.init()
    trace=root/"join-ahead"
    releases=root/"join-worker"
    lookup="select a.k,b.v from leftside a left join partners b on a.v=b.k where a.k={}"
    def sent():
        if not trace.exists():
            return []
        return [tuple(int(x)-2**31 for x in line.split()) for line in trace.read_text().splitlines()]
    with db.serve(NX_SQL_AHEAD_TRACE=str(trace),NX_SQL_VIEW_TRACE=str(releases)), db.api() as a, db.api(ADMIN) as b:
        query(b,"create table leftside(k integer primary key,v integer)")
        query(b,"create table partners(k integer primary key,v integer)")
        query(b,"insert into leftside values(1,8),(2,99),(3,null),(4,9),(11,8)")
        gen=query(b,"insert into partners values(8,10),(9,null)")["generation"]
        published(db,gen)
        original=contents(db.path)
        for _ in range(3):
            first=query(a,lookup.format(1))
            assert first["rows"]==[[1,10]] and first["generation"]==gen
        prev=sent()
        for value,expect in (("0011",[[11,10]]),(2,[[2,None]]),(3,[[3,None]]),(4,[[4,None]]),(5,[])):
            r=query(a,lookup.format(value))
            assert r["rows"]==expect and r["generation"]==gen
        assert sent()==prev+[(i,i) for i in (11,2,3,4,5)]
        inner=lookup.replace("left join","join").replace("a.k={}","{}=a.k")
        query(a,inner.format(1))
        prev=sent()
        assert query(a,inner.format(2))["rows"]==[]
        assert query(a,inner.format(3))["rows"]==[]
        assert sent()==prev+[(2,2),(3,3)]
        prev=sent()
        assert query(a,lookup.format(1)+" and b.v=11")["rows"]==[]
        assert query(a,lookup.format(2)+" and b.v=11")["rows"]==[]
        query(a,lookup.format(2147483648),"NUMERIC_OUT_OF_RANGE")
        assert sent()==prev and contents(db.path)==original
        for _ in range(2):
            assert query(a,lookup.format(1))==first
        worker=int(releases.read_text().splitlines()[-1])
        prev=sent()
        os.kill(worker,signal.SIGSTOP)
        try:
            a.write(frame(dict(statement(lookup.format(11),5),id="rebind-join")))
            a.flush()
            wait_for(lambda: sent()==prev+[(11,11)])
            published(db,query(b,"drop table partners")["generation"])
            query(b,"create table partners(v integer,k integer primary key)")
            gen=query(b,"insert into partners values(20,8)")["generation"]
            published(db,gen)
            after=contents(db.path)
        finally:
            os.kill(worker,signal.SIGCONT)
        r=receive(a)
        assert r["ok"] and r["id"]=="rebind-join" and r["generation"]==gen
        assert r["rows"]==[[11,20]] and contents(db.path)==after and sent()==prev+[(11,11)]

    gate=root/"join-gate"
    with db.serve(NX_SQL_JOIN_GATE=str(gate)), db.api() as a, db.api(ADMIN) as b:
        first=query(a,lookup.format(1))
        assert first["rows"]==[[1,20]]
        a.write(frame(statement(lookup.format(1),5)))
        a.flush()
        wait_for(gate.exists)
        try:
            changed=query(b,"update partners set v=21 where k=8")["generation"]
        finally:
            gate.unlink()
        assert receive(a)==first
        published(db,changed)
        after=contents(db.path)
        current=query(a,lookup.format(1))
        assert current["generation"]==changed and current["rows"]==[[1,21]]
        assert contents(db.path)==after and not gate.exists()


def changing_index(db, root):
    db.init()
    trace=root/"index-ahead"
    releases=root/"released-index"
    lookup="select k,v from items where v={}"
    def sent():
        if not trace.exists():
            return []
        return [tuple(int(x)-2**31 for x in line.split()) for line in trace.read_text().splitlines()]
    with db.serve(NX_SQL_AHEAD_TRACE=str(trace),NX_SQL_VIEW_TRACE=str(releases)), db.api() as a, db.api(ADMIN) as b:
        query(b,"create table items(k integer primary key,v integer)")
        query(b,"insert into items values(1,10),(2,8),(3,10),(4,null),(5,-1)")
        gen=query(b,"create index by_v on items(v)")["generation"]
        published(db,gen)
        original=contents(db.path)
        for _ in range(2):
            first=query(a,lookup.format(8))
            assert first["rows"]==[[2,8]] and first["generation"]==gen
        prev=sent()
        for value,expect in (("00010",[[1,10],[3,10]]),(99,[]),(8,[[2,8]])):
            r=query(a,lookup.format(value))
            assert r["rows"]==expect and r["indexId"]==first["indexId"] and r["generation"]==gen
        assert sent()==prev+[(10,10),(99,99),(8,8)]
        reverse="select k,v from items where {}=v"
        query(a,reverse.format(8))
        prev=sent()
        assert query(a,reverse.format(10))["rows"]==[[1,10],[3,10]]
        assert sent()==prev+[(10,10)]
        prev=sent()
        assert query(a,reverse.format(-1))["rows"]==[[5,-1]]
        assert query(a,lookup.format(10)+" and k>1")["rows"]==[[3,10]]
        assert query(a,lookup.format(8)+" and k>1")["rows"]==[[2,8]]
        query(a,lookup.format(2147483648),"NUMERIC_OUT_OF_RANGE")
        assert sent()==prev and contents(db.path)==original
        for _ in range(2):
            assert query(a,lookup.format(8))==first
        worker=int(releases.read_text().splitlines()[-1])
        prev=sent()
        os.kill(worker,signal.SIGSTOP)
        try:
            a.write(frame(dict(statement(lookup.format(10),5),id="new-plan")))
            a.flush()
            wait_for(lambda: sent()==prev+[(10,10)])
            published(db,query(b,"drop index by_v")["generation"])
            gen=query(b,"update items set v=11 where k=1")["generation"]
            published(db,gen)
            after=contents(db.path)
        finally:
            os.kill(worker,signal.SIGCONT)
        r=receive(a)
        assert r["ok"] and r["id"]=="new-plan" and r["generation"]==gen
        assert "indexId" not in r and r["rows"]==[[3,10]] and contents(db.path)==after
        assert sent()==prev+[(10,10)]
        gen=query(b,"create index by_v on items(v)")["generation"]
        published(db,gen)
        for value in (10,10,11):
            r=query(a,lookup.format(value))
            assert r["rows"]==([[3,10]] if value==10 else [[1,11]])
            assert r["generation"]==gen and r["indexId"]!=first["indexId"]
        query(b,"create table other(k integer primary key,v integer)")
        query(b,"insert into other values(8,11)")
        gen=query(b,"create index other_v on other(v)")["generation"]
        published(db,gen)
        after=contents(db.path)
        for _ in range(3):
            r=query(a,lookup.format(11))
        prev=sent()
        other=lookup.replace("items","other").format(11)
        found=query(a,other)
        assert found["rows"]==[[8,11]] and found["indexId"]!=r["indexId"]
        assert found["generation"]==gen and sent()==prev
        # The first lookup may have fetched the new table's catalog
        # before the index. The next one records the eligible frame.
        assert query(a,other)==found
        prev=sent()
        repeat=query(a,other)
        assert repeat==found and sent()==prev+[(11,11)],(repeat,found,prev,sent())
        # A closed reader cannot silently turn a sent request into a retry.
        os.kill(int(releases.read_text().splitlines()[-1]),signal.SIGKILL)
        failed=query(a,other,"INTERNAL_ERROR")
        assert "rows" not in failed and "generation" not in failed
        assert query(a,other)==found and contents(db.path)==after

    # Stop inside the reader after the only index entry and before
    # the primary lookup. The current query keeps its original snapshot.
    gate=root/"follow-gate"
    with db.serve(NX_SQL_FOLLOW_GATE=str(gate)), db.api() as a, db.api(ADMIN) as b:
        first=query(a,lookup.format(11))
        assert first["rows"]==[[1,11]]
        a.write(frame(statement(lookup.format(11),5)))
        a.flush()
        wait_for(gate.exists)
        try:
            changed=query(b,"update items set v=12 where k=1")["generation"]
        finally:
            gate.unlink()
        assert receive(a)==first
        published(db,changed)
        after=contents(db.path)
        current=query(a,lookup.format(11))
        assert current["generation"]==changed and not current["rows"]
        assert contents(db.path)==after and not gate.exists()


def final_index(db, root):
    db.init()
    gate=root/"index-gate"
    requests=root/"index-requests"
    resumes=root/"index-resumes"
    release=root/"index-release"
    lookup="select k,v from items where v=7"
    with db.serve(NX_SQL_TRACE=str(requests), NX_SQL_RESUME_TRACE=str(resumes),
                  NX_SQL_INDEX_GATE=str(gate)), db.api(ADMIN) as a,db.api(ADMIN) as b:
        query(b,"create table items(k integer primary key,v integer)")
        query(b,"insert into items values(1,7),(2,8),(3,7)")
        ready=query(b,"create index iv on items(v)")
        published(db,ready["generation"])
        first=query(a,lookup)
        assert first["rows"]==[[1,7],[3,7]] and first["generation"]==ready["generation"]
        requests.write_text("")
        a.write(frame(statement(lookup,5)))
        a.flush()
        wait_for(gate.exists)
        try:
            # Change the last match after draining the index and reading
            # the first row. The original snapshot must still hold.
            scans=requests.read_text().splitlines()
            assert [line[:2] for line in scans]==["30","20"]
            changed=query(b,"update items set v=8 where k=3")["generation"]
        finally:
            gate.unlink()
        assert receive(a)==first
        assert resumes.read_text().splitlines()==["range current"]
        published(db,changed)
        current=query(a,lookup)
        assert current["generation"]==changed and current["rows"]==[[1,7]]
        assert resumes.read_text().splitlines()[-1]=="range stale"

    with db.serve(NX_SQL_VIEW_TRACE=str(release),NX_SQL_TRACE=str(requests)),db.api(ADMIN) as a:
        before=contents(db.path)
        assert query(a,lookup)==current
        worker=release.read_text().splitlines()[-1]
        for value,keys in ((7,[1]),(8,[2,3]),(9,[]),(7,[1])):
            requests.write_text("")
            result=query(a,f"select k from items where v={value}")
            assert result["generation"]==changed and result["rows"]==[[k] for k in keys]
            assert [r[:2] for r in requests.read_text().splitlines()]==["30"]+["20"]*len(keys)
        assert release.read_text().splitlines()==[worker]*5
        for k in (2,3):
            error=query(a,f"select 1/(k-{k}) from items where v=8","DIVISION_BY_ZERO")
            assert error["tx"]=="idle" and query(a,lookup)==current
        query(a,"begin")
        query(a,CHANGE)
        assert query(a,lookup)["rows"]==[]
        query(a,"rollback")
        assert query(a,lookup)==current and contents(db.path)==before


def readers(db, root):
    db.init()
    log = root/"view.log"
    data = db.path/"data"

    def pid():
        return int(log.read_text().splitlines()[-1])

    with db.serve(NX_SQL_VIEW_TRACE=str(log)), db.api(ADMIN) as a, db.api(ADMIN) as b:
        query(b,"create table items(k integer primary key,v integer)")
        query(b,"insert into items values(1,3)")
        initial = query(a,LOOK)
        first = pid()
        assert initial["rows"]==[[3]]
        # A disconnect check must not consume the next framed request.
        pipeline=[statement(LOOK,5),statement("select k from items where v=3",5)]
        pipeline[1]["id"]="2"
        a.write(b"".join(map(frame,pipeline)))
        a.flush()
        assert receive(a)==initial
        following=receive(a)
        assert following["ok"] and following["id"]=="2" and following["rows"]==[[1]]
        assert following["generation"]==initial["generation"] and pid()==first
        for _ in range(32):
            assert query(a,LOOK)==initial and pid()==first
        # With catalog hits and an empty range, a SELECT can complete
        # between two consecutive pauses without any engine range request.
        for _ in range(3):
            empty=query(a,"select count(*),sum(v) from items where k>2147483647")
            assert empty["rows"]==[["0",None]] and empty["generation"]==initial["generation"]
            assert pid()==first
        assert query(a,LOOK)==initial and pid()==first
        # A writer must be able to reclaim space between statements.
        with next(data.glob("nodes.*")).open("rb") as fd:
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        generation = query(b,CHANGE)["generation"]
        published(db,generation)
        changed = query(a,LOOK)
        assert changed["rows"]==[[4]] and changed["generation"]==generation and pid()!=first
        current = pid()
        assert query(a,LOOK)==changed and pid()==current

        # Even a byte-for-byte replacement invalidates the old mount.
        head = data/"tree.nxb"
        other = data/"same"
        other.write_bytes(head.read_bytes())
        other.chmod(0o600)
        other.replace(head)
        assert query(a,LOOK)==changed and pid()!=current
        current = pid()
        with (data/"wal.d/b").open("ab") as tail:
            tail.write(b"short")
        assert query(a,LOOK)==changed and pid()!=current
        assert not (data/"wal.d/b").stat().st_size
        invalid_files(a,data,root)
        catalog_changes(a,b)

        query(b,"alter table items rename column v to price")
        query(a,LOOK,"UNKNOWN_COLUMN")
        query(b,"alter table items rename column price to v")
        assert query(a,LOOK)["rows"]==[[4]]
        query(a,"begin")
        held = query(a,LOOK)
        query(b,CHANGE)
        assert query(a,LOOK)==held and held["rows"]==[[4]]
        query(a,"commit")
        assert query(a,LOOK)["rows"]==[[5]]
        query(a,CHANGE)
        assert query(a,LOOK)["rows"]==[[6]]

        # Never silently retry a command on broken IPC.
        os.kill(pid(),signal.SIGKILL)
        query(a,LOOK,"INTERNAL_ERROR")
        assert query(a,LOOK)["rows"]==[[6]]
        result = check(send(a,request(CHANGE+";"+LOOK,singleTransaction=True)),None)
        begin,edit,read,commit = result["results"]
        assert begin["implicit"] and commit["implicit"] and edit["affected"]==1
        assert read["rows"]==[[7]]
        assert query(b,LOOK)["rows"]==[[6]]

    # Interrupt a different connection after WAL admission but before the
    # next head is published. The old head still matches the parked reader.
    with db.serve(NX_BULK_KILL="wal-sync",NX_SQL_VIEW_TRACE=str(log)),db.api() as reader:
        before = query(reader,LOOK)
        old = pid()
        head = (data/"tree.nxb").stat().st_ino
        assert db.cli(CHANGE,ADMIN,2)["error"]["code"]=="OUTCOME_UNKNOWN"
        assert head==(data/"tree.nxb").stat().st_ino
        assert any(f.stat().st_size for f in (data/"wal.d").iterdir())
        recovered = query(reader,LOOK)
        assert pid()!=old and recovered["rows"]==[[7]]
        assert int(recovered["generation"]["seq"])==int(before["generation"]["seq"])+1
        assert query(reader,LOOK)==recovered
    with db.serve():
        assert db.cli(LOOK)==recovered

    # An empty point response must release its pin. A parked reader may
    # never repeat that answer after another session inserts the key,
    # even when the writer exits after log sync without publishing a head.
    missing="select v from items where k=73"
    for fault in (False,True):
        options={"NX_BULK_KILL":"wal-sync"} if fault else {}
        with db.serve(NX_SQL_VIEW_TRACE=str(log),**options),db.api() as reader:
            empty=query(reader,missing)
            old=pid()
            assert not empty["rows"] and query(reader,missing)==empty and pid()==old
            head=(data/"tree.nxb").stat().st_ino
            insert="insert into items values(73,91)"
            if fault:
                failed=db.cli(insert,ADMIN,2)
                assert failed["error"]["code"]=="OUTCOME_UNKNOWN" and failed["outcome"]=="unknown"
                assert (data/"tree.nxb").stat().st_ino==head
                assert any(f.stat().st_size for f in (data/"wal.d").iterdir())
            else:
                generation=db.cli(insert,ADMIN)["generation"]
                published(db,generation)
            found=query(reader,missing)
            assert pid()!=old and found["rows"]==[[91]]
            assert int(found["generation"]["seq"])==int(empty["generation"]["seq"])+1
            if not fault:
                assert found["generation"]==generation
            saved=contents(db.path)
            assert query(reader,missing)==found and contents(db.path)==saved
        with db.serve():
            assert db.cli(missing)==found
            if not fault:
                published(db,db.cli("delete from items where k=73",ADMIN)["generation"])


def changed_under_writer(api, data, root):
    # Swap or damage each name after BEGIN, while the child owns a valid
    # snapshot. Only the locked pre-WAL check can catch this change.
    backup=root/"held"
    head=data/"tree.nxb"
    for path in (head,next(data.glob("nodes.*")),data/"wal.d",data/"wal.d/a",data/"wal.d/b"):
        for link in (False,True):
            base=query(api,"begin")["generation"]
            query(api,CHANGE)
            before=contents(data)
            mode=path.stat().st_mode & 0o777
            if link:
                path.rename(backup)
                path.symlink_to(backup.resolve())
            else:
                path.chmod(mode | 0o044)
            try:
                result=query(api,"commit","INTERNAL_ERROR")
                assert result["tx"]=="failed" and result["outcome"]=="not_committed"
            finally:
                if link:
                    path.unlink()
                    backup.rename(path)
                else:
                    path.chmod(mode)
            query(api,"rollback")
            assert contents(data)==before and query(api,LOOK)["generation"]==base


def update_rebind(db,root):
    db.init()
    trace=root/"writer-check"
    with db.serve(NX_SQL_EDIT_TRACE=str(trace)),db.api(ADMIN) as a,db.api(ADMIN) as b:
        query(a,"create table items(k integer primary key,v integer)")
        query(a,"insert into items values(1,0)")
        updated=query(a,CHANGE+" returning v")
        published(db,updated["generation"])
        rename=query(b,"alter table items rename column v to price")
        trace.write_text("")
        # The provisional catalog has no price column. A bare confirmation
        # must reject that binding before the error reaches the client.
        sql="update items set price=price+1 where k=1 returning price"
        fresh=query(a,sql)
        assert trace.read_text().splitlines()==["check stale"]
        assert fresh["rows"]==[[2]] and fresh["before"]==rename["generation"]
        assert int(fresh["generation"]["seq"])==int(rename["generation"]["seq"])+1
        empty=query(a,sql.replace("k=1","k=2"))
        assert empty["rows"]==[] and empty["affected"]==0
        assert empty["generation"]==fresh["generation"]
        assert query(b,"select price from items")["rows"]==[[2]]


def adjacent_edits(db):
    db.init()
    with db.serve(), db.api(ADMIN) as a, db.api(ADMIN) as b:
        query(a,"create table items(k integer primary key,v integer)")
        query(a,"create index by_v on items(v)")
        query(a,"insert into items values(1,10),(2,20),(3,30),(5,50),(7,70),(8,80)")
        def edit(k, expected):
            result=query(a,f"update items set v=v+1 where k={k} returning k,v")
            assert result["rows"]==([] if expected is None else [[k,expected]]),result
            assert result["affected"]==int(expected is not None)
            assert result["outcome"]==("unchanged" if expected is None else "pending")
        query(a,"begin")
        edit(1,11)
        edit(2,21)
        query(b,"update items set v=700 where k=7")
        edit(3,31)
        edit(3,32)
        edit(4,None)
        query(a,"insert into items values(4,40)")
        edit(4,41)
        query(a,"delete from items where k=5")
        edit(5,None)
        edit(7,71)
        assert query(a,"select k from items where v=71")["rows"]==[[7]]
        query(a,"commit","GENERATION_CONFLICT")
        query(a,"rollback")
        query(a,"begin")
        for k,v in ((8,81),(7,701),(6,None),(5,51),(4,None),(3,31)):
            edit(k,v)
        query(a,"commit")
        assert query(b,"select v from items where k=7")["rows"]==[[701]]
        query(a,"begin")
        edit(1,11)
        edit(2,21)
        edit(3,32)
        query(a,"rollback")
        query(b,"update items set v=200 where k=3")
        query(a,"begin")
        edit(3,201)
        query(a,"rollback")
        query(a,"begin")
        for k in (2147483645,2147483646,2147483647,-2147483646,-2147483647,-2147483648):
            edit(k,None)
        query(a,"rollback")


def update_ahead(db,root):
    db.init()
    log=root/"edits-ahead"
    log.write_text("")
    def keys():
        pairs=[list(map(int,line.split())) for line in log.read_text().splitlines()]
        assert all(a==b for a,b in pairs)
        return [a-2**31 for a,b in pairs]
    with db.serve(NX_SQL_AHEAD_TRACE=str(log)), db.api(ADMIN) as a:
        query(a,"create table items(k integer primary key,v integer)")
        query(a,"insert into items values(1,20),(10,100),(123,300)")
        edit="update items set v=v+1 where k={} returning k,v"
        query(a,"begin")
        for k,v in ((1,21),(10,101),(123,301),(123,302),(9,None)):
            answer=query(a,edit.format(k))
            assert answer["rows"]==([] if v is None else [[k,v]])
        sent=keys()
        assert sent[-3:]==[123,123,9] and len(sent)<=4,sent
        # A new projection or predicate, a new statement or transaction,
        # and a change in sign cannot borrow this read.
        assert query(a,edit.format(1)+" /* end */")["rows"]==[[1,22]]
        assert query(a,edit.format(-1))["rows"]==[]
        assert query(a,edit.format(10))["rows"]==[[10,102]]
        query(a,"rollback")
        query(a,"begin")
        assert query(a,edit.format(10))["rows"]==[[10,101]]
        assert keys()==sent
        query(a,"rollback")
        query(a,"begin")
        query(a,"alter table items rename column v to w")
        for k in (10,1,10,1):
            query(a,edit.format(k).replace("v=v","w=w").replace("k,v","k,w"))
        assert keys()==sent
        query(a,"rollback")
        query(a,"begin")
        error="update items set v=1/(v-300) where k={} returning v"
        query(a,error.format(1))
        query(a,error.format(10))
        query(a,error.format(123),"DIVISION_BY_ZERO")
        assert keys()[-1]==123
        query(a,"rollback")
        assert query(a,"select v from items where k=123")["rows"]==[[300]]


def auto_update_ahead(db,root):
    db.init()
    log=root/"auto-points"
    events=root/"auto-events"
    log.write_text("")
    def keys():
        pairs=[list(map(int,line.split())) for line in log.read_text().splitlines()]
        assert all(a==b for a,b in pairs)
        return [a-2**31 for a,b in pairs]
    with db.serve(NX_SQL_AHEAD_TRACE=str(log),NX_SQL_EDIT_TRACE=str(events)), db.api(ADMIN) as a, db.api(ADMIN) as b:
        query(a,"create table items(k integer primary key,v integer)")
        before=query(a,"insert into items values(1,20),(10,100),(123,300)")["generation"]
        edit="update items set v=v+1 where k={} returning k,v"
        for k,v in ((1,21),(10,101),(123,301),(123,302),(1,22)):
            r=query(a,edit.format(k))
            assert r["rows"]==[[k,v]] and r["before"]==before
            assert int(r["generation"]["seq"])==int(before["seq"])+1
            before=r["generation"]
        assert keys()[-3:]==[123,123,1],keys()
        # A different writer changes both the generation and the target.
        updated=query(b,edit.format(1))
        events.write_text("")
        r=query(a,edit.format(1))
        assert events.read_text().splitlines()==["range stale"]
        assert keys()[-1]==1 and r["before"]==updated["generation"] and r["rows"]==[[1,24]]
        for k in (1,10,123):
            query(a,edit.format(k))
        assert keys()[-1]==123
        empty=query(a,edit.format(9))
        assert not empty["affected"] and empty["rows"]==[] and keys()[-1]==9
        sent=keys()
        query(a,edit.format(10))
        query(a,edit.format(123)+" /* changed */")
        query(a,edit.format(-1))
        assert keys()==sent
        for k in (1,10,123):
            last=query(a,edit.format(k))["generation"]
        sent=keys()
        # Exercise stale binding, not contention with the previous writer's
        # asynchronous checkpoint. Submit the DDL exactly once.
        published(db,last)
        changed=query(b,"alter table items rename column v to price")
        assert changed["before"]==last
        query(a,edit.format(10),"UNKNOWN_COLUMN")
        assert keys()==sent+[10]
        r=query(a,"select k,price from items")
        assert r["generation"]==changed["generation"] and sorted(r["rows"])==[[1,26],[10,104],[123,305]]
    with db.serve(), db.api(ADMIN) as a:
        assert sorted(query(a,"select k,price from items")["rows"])==sorted(r["rows"])


def writer_catalog(db, root):
    db.init()
    misses=root/"catalog-misses"
    events=root/"writer-resumes"
    with db.serve(NX_SQL_CATALOG_MISS=str(misses),NX_SQL_EDIT_TRACE=str(events)), db.api(ADMIN) as a, db.api(ADMIN) as b:
        query(a,"create table items(k integer primary key,v integer)")
        inserted=query(a,"insert into items values(1,3)")
        events.write_text("")
        misses.write_text("")
        last=inserted["generation"]
        for i in range(4,8):
            updated=query(a,CHANGE+" returning v")
            assert updated["rows"]==[[i]] and updated["before"]==last
            last=updated["generation"]
        assert events.read_text().splitlines()==["range current"]*4
        assert not misses.read_text(),misses.read_text()
        # Both local and competing schema changes invalidate definitions.
        query(a,"alter table items rename column v to price")
        misses.write_text("")
        update="update items set price=price+1 where k=1 returning price"
        updated=query(a,update)
        assert updated["rows"]==[[8]]
        assert set(misses.read_text().splitlines())=={"10","11","12","13"}
        published(db,updated["generation"])
        assert query(b,"alter table items rename column price to v")["before"]==updated["generation"]
        events.write_text("")
        query(a,update,"UNKNOWN_COLUMN")
        assert events.read_text().splitlines()==["range stale"]
        assert query(a,CHANGE+" returning v")["rows"]==[[9]]
        query(a,"begin")
        query(a,"alter table items rename column v to price")
        assert query(a,update)["rows"]==[[10]]
        query(a,"commit")
        assert query(a,update)["rows"]==[[11]]
        assert query(b,"select price from items")["rows"]==[[11]]

        # Reuse the base definitions, never the private changes. Warm the
        # cache before changing both the column name and its index in this tx.
        query(b,"begin")
        assert query(b,update)["rows"]==[[12]]
        misses.write_text("")
        for i in range(13,16):
            assert query(b,update)["rows"]==[[i]]
        assert not misses.read_text(),misses.read_text()
        assert query(a,"select price from items")["rows"]==[[11]]
        query(b,"alter table items rename column price to v")
        query(b,"create index items_v on items(v)")
        misses.write_text("")
        assert query(b,CHANGE+" returning v")["rows"]==[[16]]
        assert set(misses.read_text().splitlines())=={"10","11","12","13"}
        assert query(b,"select k from items where v=16")["rows"]==[[1]]
        query(b,"rollback")
        assert query(b,"select price from items")["rows"]==[[11]]
        query(b,"begin")
        assert query(b,update)["rows"]==[[12]]
        query(b,"alter table items rename column price to v")
        assert query(b,CHANGE+" returning v")["rows"]==[[13]]
        query(b,"commit")
        assert query(a,"select v from items")["rows"]==[[13]]
        assert query(b,CHANGE+" returning v")["rows"]==[[14]]

        # A successful row-only COMMIT can retain definitions for BEGIN
        # and the very first edit. Check a competing DDL before resuming.
        query(b,"begin")
        assert query(b,CHANGE+" returning v")["rows"]==[[15]]
        query(b,"commit")
        misses.write_text("")
        query(b,"begin")
        assert query(b,CHANGE+" returning v")["rows"]==[[16]]
        committed=query(b,"commit")
        assert committed["outcome"]=="committed"
        assert not misses.read_text(),misses.read_text()
        # The last row-only commit may still be publishing the new root.
        # Test catalog invalidation after publication, without retrying DDL.
        published(db,committed["generation"])
        renamed=query(a,"alter table items rename column v to price")
        assert renamed["before"]==committed["generation"]
        misses.write_text("")
        query(b,"begin")
        assert query(b,update)["rows"]==[[17]]
        assert set(misses.read_text().splitlines())=={"10","11","12","13"}
        query(b,"rollback")
        # The four complete base replies can survive a row-only rollback,
        # but the private rows cannot. Recheck the generation on each BEGIN.
        misses.write_text("")
        events.write_text("")
        for i in range(2):
            assert query(b,"begin")["generation"]==renamed["generation"]
            assert query(b,update)["rows"]==[[17]]
            assert query(b,update)["rows"]==[[18]]
            query(b,"rollback")
        assert not misses.read_text(),misses.read_text()
        assert events.read_text().splitlines()==["check current"]*2
        # Never retain private DDL. Confirm the old definition after undo.
        query(b,"begin")
        query(b,"alter table items rename column price to v")
        assert query(b,CHANGE+" returning v")["rows"]==[[17]]
        query(b,"rollback")
        misses.write_text("")
        query(b,"begin")
        assert query(b,update)["rows"]==[[17]]
        assert set(misses.read_text().splitlines())=={"10","11","12","13"}
        query(b,"rollback")
        # Another connection publishes a new definition after row-only undo.
        changed=query(a,"alter table items add column extra integer")
        misses.write_text("")
        assert query(b,"begin")["generation"]==changed["generation"]
        assert query(b,update)["rows"]==[[17]]
        assert set(misses.read_text().splitlines())=={"10","11","12","13"}
        query(b,"commit")
        assert query(a,"select price from items")["rows"]==[[17]]


def writers(db, root):
    db.init()
    trace=root/"writers.log"
    data=db.path/"data"
    def pid():
        return int(trace.read_text().splitlines()[-1])

    with db.serve(NX_SQL_WRITER_TRACE=str(trace)), db.api(ADMIN) as a, db.api(ADMIN) as b:
        query(a,"create table items(k integer primary key,v integer)")
        initial=query(a,"insert into items values(1,0)")
        first=pid()
        # Resolve schema and index definitions again after catalog changes.
        for sql in ("create table scratch(k integer primary key,v integer)",
                    "insert into scratch values(1,3),(2,4)",
                    "alter table scratch add column extra integer default 7",
                    "create index scratch_v on scratch(v)",
                    "drop index scratch_v","drop table scratch"):
            r=query(a,sql)
            assert r["outcome"]=="committed" and pid()==first
            assert r["before"]==initial["generation"]
            initial=r
        for i in range(1,33):
            old_head=(data/"tree.nxb").stat().st_ino
            r=query(a,CHANGE+" returning k,v")
            published(db,r["generation"])
            assert (data/"tree.nxb").stat().st_ino!=old_head
            assert r["rows"]==[[1,i]] and pid()==first
            assert int(r["generation"]["seq"])==int(initial["generation"]["seq"])+i
        assert not any(p.stat().st_size for p in (data/"wal.d").iterdir())
        for path in (data,next(data.glob("nodes.*"))):
            fd=os.open(path,os.O_RDONLY)
            try:
                fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            finally:
                os.close(fd)
        # Do not reuse retired space while another transaction holds it.
        nodes=next(data.glob("nodes.*"))
        previous=nodes.stat()
        query(b,"begin")
        assert nodes.stat().st_mtime_ns==previous.st_mtime_ns, (previous.st_mtime_ns,nodes.stat().st_mtime_ns)
        pinned=query(b,LOOK)
        assert pinned["rows"]==[[32]]
        for i in range(33,37):
            written=query(a,CHANGE+" returning v")
            assert written["rows"]==[[i]]
            assert pid()==first, (i,first,pid())
        published(db,written['generation'])
        assert query(b,LOOK)==pinned
        query(b,CHANGE)
        query(b,"commit","GENERATION_CONFLICT")
        query(b,"rollback")
        query(a,"begin")
        query(a,CHANGE)
        query(a,"rollback")
        assert query(a,CHANGE+" returning v")["rows"]==[[37]]
        assert pid()==first
        query(a,"begin")
        query(a,CHANGE)
        query(a,CHANGE)
        query(a,"commit")
        assert pid()==first
        assert query(b,CHANGE+" returning v")["rows"]==[[40]]
        # The parked writer must switch roots before its first range read.
        assert query(a,CHANGE+" returning v")["rows"]==[[41]]
        assert pid()!=first
        os.kill(pid(),signal.SIGKILL)
        query(a,CHANGE,"INTERNAL_ERROR")
        assert query(a,LOOK)["rows"]==[[41]]
        query(a,CHANGE)
        result=check(send(a,request(CHANGE+";"+LOOK,singleTransaction=True)),None)
        assert result["results"][2]["rows"]==[[43]]
        assert query(b,LOOK)["rows"]==[[42]]
        changed_under_writer(b,data,root)

    # Discard a parked writer with an unchanged head but unpublished WAL.
    with db.serve(NX_SQL_WRITER_TRACE=str(trace),NX_BULK_KILL="wal-sync"), db.api(ADMIN) as a:
        query(a,"begin")
        query(a,"rollback")
        old=pid()
        assert db.cli(CHANGE,ADMIN,2)["error"]["code"]=="OUTCOME_UNKNOWN"
        query(a,"begin")
        assert query(a,LOOK)["rows"]==[[43]]
        query(a,"rollback")
        assert pid()!=old
    with db.serve():
        assert db.cli(LOOK)["rows"]==[[43]]
    # Crash with a synced WAL and an empty, unpublished head. Recovery
    # and the next write must preserve the orphan and replay exactly once.
    existing=set(data.glob(".bulk.*"))
    with db.serve(NX_BULK_KILL="sql-head-created"), db.api(ADMIN) as a:
        assert query(a,CHANGE,"OUTCOME_UNKNOWN")["outcome"]=="unknown"
    spare,=set(data.glob(".bulk.*"))-existing
    orphan=spare.stat().st_ino
    with db.serve(), db.api(ADMIN) as a:
        assert query(a,LOOK)["rows"]==[[44]]
        assert query(a,CHANGE+" returning v")["rows"]==[[45]]
        assert spare.stat().st_ino==orphan and spare.read_bytes()==b""
    # The engine was forked before BEGIN assigned its deadline. Pass the
    # actual transaction deadline to the child at the WAL admission gate.
    with db.serve(NX_SQL_SHORT_TX="1",NX_SQL_BARRIER="1"), db.api(ADMIN) as a:
        query(a,"begin")
        query(a,CHANGE)
        a.write(frame(statement("commit",5)))
        a.flush()
        gate=wait_for(lambda: next(db.path.glob(".writer.*"),None))
        time.sleep(.65)
        gate.unlink()
        r=receive(a)
        assert r["error"]["code"]=="TRANSACTION_TIMEOUT" and r["tx"]=="failed", r
        query(a,"rollback")
        assert query(a,LOOK)["rows"]==[[45]]

    # Losing the combined acknowledgement after releasing the pin is
    # still an unknown result. Never replay the transaction.
    with db.serve(NX_BULK_KILL="sql-unpinned"), db.api(ADMIN) as a:
        query(a,"begin")
        query(a,CHANGE)
        assert query(a,"commit","OUTCOME_UNKNOWN")["outcome"]=="unknown"
    with db.serve(), db.api(ADMIN) as a:
        assert query(a,LOOK)["rows"]==[[46]]
        query(a,"begin")
        query(a,CHANGE)
        assert query(a,"commit")["outcome"]=="committed"
        fd=os.open(next(data.glob("nodes.*")),os.O_RDONLY)
        try:
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        finally:
            os.close(fd)
        assert query(a,LOOK)["rows"]==[[47]]
    for i,point in enumerate(("sql-commit-part","sql-commit-token","sql-commit-seq"),48):
        with db.serve(NX_BULK_KILL=point), db.api(ADMIN) as a:
            assert query(a,CHANGE,"OUTCOME_UNKNOWN")["outcome"]=="unknown"
        with db.serve(), db.api() as reader:
            assert query(reader,LOOK)["rows"]==[[i]]


if __name__=="__main__":
    with TemporaryDirectory() as output:
        build(Path(sys.argv[1]),Path(output),faults=True)
        for profile in ("debug","release"):
            with TemporaryDirectory() as temp:
                root=Path(temp)
                combined(Database(Path(output)/profile/"naxus-dbms",root/"combined"),root)
                read_ahead(Database(Path(output)/profile/"naxus-dbms",root/"ahead"),root)
                changing_bounds(Database(Path(output)/profile/"naxus-dbms",root/"vary"),root)
                pipelined_update(Database(Path(output)/profile/"naxus-dbms",root/"pipelined"))
                leaf_reuse(Database(Path(output)/profile/"naxus-dbms",root/"leaves"),root)
                final_range(Database(Path(output)/profile/"naxus-dbms",root/"range"),root)
                final_index(Database(Path(output)/profile/"naxus-dbms",root/"index"),root)
                fixed_join(Database(Path(output)/profile/"naxus-dbms",root/"join-fixed"),root)
                changing_join(Database(Path(output)/profile/"naxus-dbms",root/"join-change"),root)
                changing_index(Database(Path(output)/profile/"naxus-dbms",root/"index-change"),root)
                readers(Database(Path(output)/profile/"naxus-dbms",root/"db"),root)
                writers(Database(Path(output)/profile/"naxus-dbms",root/"writers"),root)
                writer_catalog(Database(Path(output)/profile/"naxus-dbms",root/"catalog"),root)
                adjacent_edits(Database(Path(output)/profile/"naxus-dbms",root/"adjacent"))
                update_ahead(Database(Path(output)/profile/"naxus-dbms",root/"update-ahead"),root)
                auto_update_ahead(Database(Path(output)/profile/"naxus-dbms",root/"auto-ahead"),root)
                update_rebind(Database(Path(output)/profile/"naxus-dbms",root/"rebind"),root)
                print(profile,"writer reuse, pinning, conflicts, rollback, IPC, preview and recovery OK")
                print(profile,"idle reader reuse, file checks, locks, generations, DDL, transactions, IPC, preview and WAL OK")
