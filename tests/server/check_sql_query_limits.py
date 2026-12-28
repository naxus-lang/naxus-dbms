"""Real row, group, JSON envelope, depth and working storage boundaries."""
import json
import struct
from zlib import crc32
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.server.check_sql_queries import query
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, Database, published, request
from tools.build.sql import ROOT


def size(obj):
    return len(json.dumps(obj,separators=(',',':')).encode())


def raw_query(f, sql, ident="1"):
    data = json.dumps(dict(request(sql, 5), id=ident)).encode()
    f.write(struct.pack("!I", len(data)) + data)
    f.flush()
    length, = struct.unpack("!I", f.read(4))
    assert 0 < length <= 65536
    raw = f.read(length)
    assert len(raw) == length
    reply = json.loads(raw)
    assert reply["id"] == ident and reply["v"] == 5
    return length, reply


def broken_tail(db):
    # A valid prefix can arrive before the reader checks the last value.
    # Its CRC error still takes precedence over a first-row evaluation error.
    db.init()
    with db.serve(),db.api(ADMIN) as f:
        query(f,'create table far(k integer primary key,v integer)')
        for i in range(0,4096,256):
            end=query(f,'insert into far values '+','.join(f'({j},{j+1000000})' for j in range(i,i+256)))
    published(db,end['generation'])
    tree,=(db.path/'data').glob('nodes.*')
    original=tree.read_bytes()
    value=b'\x01\x01\x00'+(2**31+1004095).to_bytes(4,'big')
    at=original.rindex(value)+len(value)
    assert original[at:at+4]==crc32(value).to_bytes(4,'big')
    with tree.open('r+b') as fd:
        fd.seek(at)
        fd.write(bytes([original[at]^1]))
    before=contents(db.path)
    with db.serve(),db.api(ADMIN) as f:
        for sql in ('select sum(1/k) from far','select count(*) from far'):
            assert query(f,sql,'INTERNAL_ERROR')['tx']=='idle'
            # Prime a reusable reader with an intact row. A range that has
            # already sent its first block must still check the broken tail.
            point=query(f,'select k,v from far where k=2')
            assert point['rows']==[[2,1000002]]
            assert query(f,sql,'INTERNAL_ERROR')['tx']=='idle'
            assert query(f,'select k,v from far where k=2')==point
    assert contents(db.path)==before


def limits(db):
    db.init()
    with db.serve(),db.api(ADMIN) as f:
        query(f,'create table mass(k integer primary key)')
        query(f,'create table vacant(id integer primary key)')
        for i in range(0,65536,900):
            query(f,'insert into mass values '+','.join(f'({x})' for x in range(i,min(i+900,65536))))
        assert query(f,'select count(*) from mass')['rows']==[['65536']]
        # The engine may still be sending COPY when evaluation fails.
        # No partial result, leaked bytes or generation change on the next scan.
        sample='select count(*),sum(k) from mass where k<4096'
        baseline=query(f,sample)
        assert baseline['rows']==[['4096',str(sum(range(4096)))]]
        for key in (0,2048,4095):
            error=query(f,f'select sum(1/(k-{key})) from mass where k<4096','DIVISION_BY_ZERO')
            assert error['tx']=='idle'
            again=query(f,sample)
            assert again['rows']==baseline['rows'] and again['generation']==baseline['generation']
        join='select count(*) from mass m left join vacant v on v.id+1=m.k'
        member='select 2 in (select k from mass)'
        assert query(f,join)['rows']==[['65536']]
        assert query(f,member)['rows']==[[True]]
        group='select k from mass where k<{} group by k having count(*)>1'
        assert query(f,group.format(16384))['rows']==[]
        query(f,group.format(16385),'LIMIT_EXCEEDED')
        # Each aggregate needs a count/state pair per group. Keep the input
        # and result cardinality fixed while exceeding the byte budget.
        def wide(n):
            return 'select '+','.join(['sum(k)']*n)+' from mass where k<16000 group by k having count(*)>1'
        assert query(f,wide(32))['rows']==[]
        query(f,wide(64),'LIMIT_EXCEEDED')
        assert query(f,'select '+'('*64+'1'+')'*64)['rows']==[[1]]
        query(f,'select '+'('*65+'1'+')'*65,'LIMIT_EXCEEDED')
        assert query(f,'select 1'.ljust(8192))['rows']==[[1]]
        query(f,'select 1'.ljust(8193),'LIMIT_EXCEEDED')
        shape='select 1 as {} from mass where k<{}'
        base=size(query(f,shape.format('a',1)))
        more,pad=divmod(65536-base,4)
        length,good=raw_query(f,shape.format('a'*(1+pad),1+more))
        assert good['ok'] and length==size(good)==65536 and len(good['rows'])==1+more
        _,bad=raw_query(f,shape.format('a'*(2+pad),1+more))
        assert not bad['ok'] and bad['error']['code']=='LIMIT_EXCEEDED'
        assert 'rows' not in bad and 'columns' not in bad and not bad['error']['retryable']
        _,again=raw_query(f,'select k from mass where k=1','読取/\\\"\n')
        assert again['ok'] and again['rows']==[[1]] and again['generation']==good['generation']
        old=good['generation']
        query(f,'begin')
        query(f,'insert into mass values(65536)')
        error=query(f,member,'LIMIT_EXCEEDED')
        assert error['tx']=='failed'
        query(f,'commit','TRANSACTION_ABORTED')
        query(f,'rollback')
        assert query(f,'select count(*) from mass')['generation']==old
        query(f,'insert into mass values(65536)')
        query(f,join,'LIMIT_EXCEEDED')
        query(f,member,'LIMIT_EXCEEDED')
        # Reading input for an aggregate has no materialized-row limit.
        assert query(f,'select count(*),sum(k) from mass')['rows']==[['65537',str(sum(range(65537)))]]
        assert query(f,'select k from mass where k=65536')['rows']==[[65536]]
    with db.serve():
        assert db.cli('select count(*) from mass')['rows']==[['65537']]


if __name__=='__main__':
    for mode in ('debug','release'):
        with TemporaryDirectory() as tmp:
            limits(Database(ROOT/'out'/mode/'naxus-dbms',Path(tmp)/'db'))
            broken_tail(Database(ROOT/'out'/mode/'naxus-dbms',Path(tmp)/'broken'))
            print(mode,'65536/65537 rows and JSON bytes, 16384/16385 groups, depth, memory, rollback OK')
