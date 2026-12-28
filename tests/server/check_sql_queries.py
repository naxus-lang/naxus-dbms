"""Common SQL, including duplicate rows, NULL-only rows and exact AVG output."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.fixtures.cluster import cluster
from tests.server.sql_fixture import ADMIN, Database, request, send
from tools.build.sql import ROOT

SETUP = [
    'create table units (id integer primary key, zone integer, n integer)',
    'create table costs (zone integer, id integer primary key, rate integer)',
    'create table vacant (k integer primary key)',
    'insert into units values (-2147483648,4,2147483647),(-1,2,-2),(0,null,null),'
    '(1,2,3),(2,2,3),(3,4,1),(4,7,null),(2147483647,9,-2147483648)',
    'insert into costs values (2,-1,7),(2,0,7),(4,1,null),(null,2,0),(5,3,-1)',
]
QUERIES = [
    "select count(*),sum(n) from units where id>=-1 and id<4",
    "select avg(n) from units where 4>=id and -1<id",
    "select count(*),sum(n) from units where id>1 and id<1",
    "select count(*),sum(n) from units where id>=-1 and n>1",
    "select n,count(*) from units group by n",
    'select 1 as constant, u.id, (u.n / 2) as half from units as u',
    # Alternate live row references, restored group keys and saved join rows.
    'select id,n,n,n-n from units where zone=2 or n is null',
    'select zone,sum(n) from units where zone in (select zone from costs where rate=7) '
    'group by zone having count(n)>0',
    'select u.id,c.rate from units u left join costs c on u.zone=c.zone '
    'where u.id in (select id from units where n is null or zone=2)',
    'select a.*,b.* from units a inner join costs b on a.zone=b.zone',
    'select a.zone,b.rate from units a join costs b on b.zone=a.zone',
    'select a.zone,b.rate from units a left outer join costs b on a.zone=b.zone and b.rate>7',
    'select a.zone,b.rate from units a left join costs b on a.zone=b.zone where b.rate>7',
    'select a.id,b.id from units a left join costs b on a.zone=b.zone where b.rate is null',
    'select a.id,b.id from units a left join costs b on a.zone=b.zone and a.id>0 where b.id is null',
    'select a.id,b.id from units a join costs b on b.id=a.zone',
    'select a.id,b.id from units a join units b on a.zone=b.zone and a.id<>b.id',
    'select a.id,b.id from units a left join costs b on a.id<b.id or a.zone is null',
    'select a.id,b.k from units a left join vacant b on b.k=a.zone',
    'select a.k,b.id from vacant a left join units b on b.zone=a.k',
    'select u.zone, count(*), count(c.id), sum(c.rate), min(c.rate), max(c.rate), avg(c.rate) '
    'from units u left join costs c on u.zone=c.zone group by u.zone having count(*)>=1',
    'select zone, n, count(*) from units group by zone,n having count(*)>1 or n is null',
    'select n from units group by n',
    'select count(*), count(n), sum(n), min(n), max(n), avg(n) from units',
    'select avg(n), sum(n) from units where zone=4',
    'select avg(n) from units where zone=2',
    'select avg(n) from units where id in (select id from costs)',
    'select sum(n), avg(n), min(n), max(n), count(n), count(*) from units where n is null',
    'select count(*),sum(k),avg(k),max(k),min(k) from vacant',
    'select sum(k) from vacant',
    'select sum(k) from vacant group by k',
    'select count(*) from vacant having count(*)=0',
    'select 1 from vacant having count(*)>0',
    # A single group exists even without a source, rows or aggregate slots.
    'select count(*),sum(2),avg(-3) having count(*)=1',
    'select 17 from vacant having 1=1',
    'select 17 from units having 1=2',
    'select count(*),sum(n),avg(n) from units where id>2147483647 having count(*)=0',
    'select count(*),count(c.id),sum(c.rate) from units u left join costs c on u.zone=c.zone '
    'having count(c.id)>0',
    'select count(*),sum(n) from units where zone in (select zone from costs group by zone having count(*)>1) '
    'having count(*) in (select count(*) from units where zone=2)',
    'select zone, sum(n) from units group by zone having avg(n)>=0 and sum(n)>2',
    'select id from units where zone in (select zone from costs)',
    'select id from units where zone not in (select zone from costs)',
    'select id, zone in (select zone from costs), zone not in (select zone from costs) from units',
    'select id,zone in (select k from vacant),zone not in (select k from vacant) from units',
    'select id from units where exists(select 1 from costs where rate=-1)',
    'select id from units where not exists(select 1 from costs where rate>100)',
    'select exists(select count(*) from vacant),exists(select 1 from vacant)',
    'select id from units where zone in (select zone from costs group by zone having count(*)>1)',
    'select id from units where zone in (select a.zone from costs a join units b on a.id=b.id)',
    'select a.id,b.id from units a left join costs b on a.zone=b.zone '
    'and b.id in (select id from costs where rate=7) where not exists (select k from vacant)',
    'select n is not null, not (n=3 or zone<>2), n>=1 and n<4 from units',
    'select zone, count(*) from units where id<>2 group by zone having count(*) in (select count(*) from costs group by zone)',
    'select id from units where 2=zone and (n>=0 or n is null)',
    'select id from units where zone=2 or id=-2147483648',
    'select max(n),min(n),sum(n),avg(n) from units where id=2147483647',
    'select avg(n) from units where n is not null and id<3',
    'select avg(id) from costs where id<=1',
    'select id, avg(n) from units group by id',
    'select 1,null is null,not null, null=1,null<>1',
]
for x in ('1=1','1=2','1=null'):
    for y in ('1=1','1=2','1=null'):
        QUERIES.append(f'select ({x}) and ({y}), ({x}) or ({y}), not ({x})')


def query(f, sql, error=None, v=5):
    r = send(f, request(sql, v))
    assert r['v'] == v and r['ok'] == (error is None), (sql, r)
    if error:
        assert r['error']['code'] == error and not r['error']['retryable'], (sql, r)
        assert not {'columns', 'rows', 'plan'}.intersection(r)
    return r


def as_text(v):
    if v is None:
        return 'NULL'
    if type(v) is bool:
        return 't' if v else 'f'
    return str(v)


def scalar_cases():
    # Two matches per row make the sum 2**32, a valid BIGINT even though
    # the same bits mark NULL in the input cells. Compare a keyed group.
    select = ('select count(*),count(a.n),sum(a.n),sum(a.n+0),min(a.n),max(a.n),avg(a.n) '
              'from units a join costs b on b.zone=2 where a.zone=4')
    for grouping in ('',' group by a.zone'):
        yield (select+grouping+' having count(*)=4 and avg(a.n)=1073741824',
               [['4','4','4294967296','4294967296',1,2147483647,'1073741824.00000000']])
    # An inner scalar result survives as an IN member, but its accumulator
    # must not carry into the outer group or a later HAVING-only aggregate.
    yield ('select count(*),sum(n) from units where zone in (select min(zone) from costs) '
           'having min(n)=-2 and max(n)=3', [['3','4']])
    yield 'select 11 from units having count(n)=6 and sum(n)=4', [[11]]
    yield 'select count(*),count(n),sum(n) from units where n is null having sum(n) is null', [['2','0',None]]


def scalar_groups(f):
    for sql, expected in scalar_cases():
        assert query(f,sql)['rows']==expected,sql


def aggregate_boundaries(f):
    # Include the rows immediately before, on and after disconnect checks.
    query(f,"create table sample(k integer primary key,v integer)")
    select="select count(*),count(v),sum(v),sum(v+1),min(v),max(v) from sample"
    values=[]
    for n in (0,1,255,256,257,511,512,513):
        start=len(values)
        if start<n:
            values.extend(None if k%256==0 else k-257 for k in range(start,n))
            data=",".join(f"({k},{'null' if values[k] is None else values[k]})" for k in range(start,n))
            query(f,"insert into sample values "+data)
        present=[v for v in values if v is not None]
        row=[str(n),str(len(present)),None,None,None,None]
        if present:
            row[2:]=[str(sum(present)),str(sum(present)+len(present)),min(present),max(present)]
        for predicate in (""," where k>=0"):
            assert query(f,select+predicate)["rows"]==[row]
        assert query(f,"select 1 from sample having count(*)="+str(n))["rows"]==[[1]]
        mixed="select count(*),sum(v),count(*),count(v),count(*) from sample having count(*)="
        assert query(f,mixed+str(n))["rows"]==[[str(n),row[2],str(n),row[1],str(n)]]
        assert query(f,mixed+str(n+1))["rows"]==[]
        assert query(f,"select count(*),count(*) from sample")["rows"]==[[str(n),str(n)]]
        assert query(f,"select sum(v),count(*) from sample")["rows"]==[[row[2],str(n)]]
        assert query(f,"select count(*),sum(v) from sample")["rows"]==[[str(n),row[2]]]
        for expr in ("avg(v)","avg(k)","sum(k)"):
            sql=f"select count(*),{expr},count(*) from sample"
            assert query(f,sql)["rows"]==query(f,sql+" where k>=0")["rows"]
        assert query(f,"select 1 from sample having sum(v) is null")["rows"]==([] if present else [[1]])
    for k in (0,255,256,512):
        query(f,f"select sum(1/(k-{k})) from sample","DIVISION_BY_ZERO")
        query(f,f"select count(*),sum(1/(k-{k})),count(*) from sample","DIVISION_BY_ZERO")
    query(f,"begin")
    query(f,"delete from sample where k=256")
    assert query(f,"select count(*) from sample")["rows"]==[["512"]]
    query(f,"rollback")
    assert query(f,"select count(*) from sample")["rows"]==[["513"]]
    # Two full intervals at each signed extreme or NULL, then a tail.
    for table,value in (("neg",-2147483648),("pos",2147483647),("missing",None)):
        query(f,f"create table {table}(k integer primary key,v integer)")
        literal="null" if value is None else str(value)
        for start in range(0,512,128):
            data=",".join(f"({k},{literal})" for k in range(start,start+128))
            query(f,f"insert into {table} values "+data)
        query(f,f"insert into {table} values (512,17)")
        total=str((value or 0)*512+17)
        assert query(f,f"select count(*),sum(v) from {table}")["rows"]==[["513",total]]
        sql=f"select avg(v) from {table}"
        assert query(f,sql)["rows"]==query(f,sql+" where k>=0")["rows"]


def compare(db, pg):
    db.init()
    with db.serve(), db.api(ADMIN) as f:
        assert db.cli(r'\dt')['rows'] == []
        for stmt in SETUP:
            pg.sql(stmt)
            query(f,stmt)
        # COPY gives an explicit null marker. A single null cell must never
        # disappear when psql's whitespace is stripped. Domain is numeric/bool.
        expected = {}
        for stmt in QUERIES:
            rows = pg.sql(f"COPY ({stmt}) TO STDOUT WITH (FORMAT CSV, NULL 'NULL')")
            expected[stmt] = Counter(tuple(s.split(',')) for s in rows.splitlines())
        assert expected['select sum(k) from vacant'] == Counter({('NULL',):1})
        for index in (False,True):
            if index:
                for ddl in ('create index ixu on units(zone)', 'create index ixc on costs(zone)'):
                    query(f,ddl)
                    pg.sql(ddl)
            for stmt in QUERIES:
                r = query(f,stmt)
                got = Counter(tuple(map(as_text,row)) for row in r['rows'])
                assert got == expected[stmt], (stmt, got, expected[stmt])
            scalar_groups(f)
        r = query(f,'select count(*) as total, sum(n), min(n), max(n), avg(n) from units where zone=4')
        assert [c['type'] for c in r['columns']] == ['BIGINT','BIGINT','INTEGER','INTEGER','NUMERIC']
        assert r['columns'][0]['name']=='total' and r['rows'][0][:2]==['2','2147483648']
        # Legacy labels must not leak through a v5 statement on the same connection.
        assert query(f,'select 1 as legacy',v=4)['columns'][0]['name']=='legacy'
        mixed=query(f,'select CoUnT(*) as fresh,SuM(n) from units where zone=4')
        assert mixed['columns'][0]['name']=='fresh' and mixed['rows']==[['2','2147483648']]
        assert query(f,'select 1',v=4)['columns'][0]['name']=='?column?'
        assert query(f,'select sum(n) from units where id>=-1')['rows']==[['-2147483643']]
        assert query(f,'select exists(select 1/0 from costs)')['rows']==[[True]]
        # Overflow on the last primary key must discard the partial aggregate.
        query(f,'begin')
        query(f,'update units set n=42 where id=3')
        assert query(f,'select sum(n-1) from units','NUMERIC_OUT_OF_RANGE')['tx']=='failed'
        query(f,'select count(*) from units','TRANSACTION_ABORTED')
        query(f,'rollback')
        assert query(f,'select count(*),sum(n) from units where zone=4')['rows']==[['2','2147483648']]
        for name in ('units','costs','vacant'):
            pg.sql('drop table '+name)
        query(f,'create table having (join integer primary key, count integer, avg integer, left integer)')
        query(f,'insert into having values(1,2,3,4)')
        assert query(f,'select join,count,avg,left from having')['rows']==[[1,2,3,4]]
        # A contextual name becomes a function only before an opening parenthesis.
        assert query(f,'select h.count as n,h.avg from having h where h.join=1')['rows']==[[2,3]]
        assert query(f,'select CoUnT /* c */ (avg),SuM(count) from having')['rows']==[['1','2']]
        rows=query(f,'select ExIsTs -- x\n(select 1 from having where count=2)')['rows']
        assert rows==[[True]] and rows[0][0] is True
        assert 'plan' in query(f,'explain select count,avg from having where join=1')
        for sql,code,at in [('select count /*','SYNTAX_ERROR',13),
                            ("select avg '",'SYNTAX_ERROR',11),
                            ('select unknown /* foo */ (count) from having','UNSUPPORTED',7)]:
            assert query(f,sql,code)['error']['byteOffset']==at
        assert query(f,'select count,avg from having where join=1')['rows']==[[2,3]]
        for stmt, code in [
            ('select id from costs a join units b on a.id=b.id','AMBIGUOUS_COLUMN'),
            ('select * from costs a join units b on id=b.id','AMBIGUOUS_COLUMN'),
            ('select units.id from units as u','UNKNOWN_COLUMN'),
            ('select n as alias from units where alias=3','UNKNOWN_COLUMN'),
            ('select * from units a join units a on a.id=a.id','DUPLICATE_ALIAS'),
            ('select * from units where n','TYPE_ERROR'),
            ('select * from units where exists(select 1 from costs c where c.id=units.id)','UNSUPPORTED'),
            ('select * from units where zone in (select id,zone from costs)','COLUMN_COUNT_MISMATCH'),
            ('select * from units where exists(select 1 from costs where exists(select 1))','UNSUPPORTED'),
            ('select n,count(*) from units','GROUPING_ERROR'),
            ('select n from units group by zone','GROUPING_ERROR'),
            ('select sum(count(*)) from units','GROUPING_ERROR'),
            ('select * from units where count(*)>2','GROUPING_ERROR'),
            ('select id from units where id=1; select 2','SYNTAX_ERROR'),
            ('select n+1 from units','NUMERIC_OUT_OF_RANGE'),
            ('select sum(n+1) from units','NUMERIC_OUT_OF_RANGE'),
            ('select n/0 from units','DIVISION_BY_ZERO'),
            ('select * from units order by id','UNSUPPORTED'),
            ('select * from units a join costs b on a.zone=b.zone join vacant c on c.k=a.id','UNSUPPORTED'),
        ]:
            query(f,stmt,code)
            if code not in ('NUMERIC_OUT_OF_RANGE','DIVISION_BY_ZERO'):
                query(f,'explain '+stmt,code)
        query(f,'select 1 from arbitrary','UNSUPPORTED',4)
        query(f,'explain select 1','UNSUPPORTED',4)
        query(f,'select count(*) from units','UNSUPPORTED',4)
        assert query(f,'select n from units where zone=4',v=4)['indexId']==1
        aggregate_boundaries(f)


if __name__ == '__main__':
    with cluster() as pg:
        print('PostgreSQL', pg.sql('SHOW server_version'))
        for mode in ('debug','release'):
            with TemporaryDirectory() as tmp:
                compare(Database(ROOT/'out'/mode/'naxus-dbms',Path(tmp)/'db'),pg)
                print(mode,len(QUERIES),'common queries, indexed and unindexed, types and rejections OK')
