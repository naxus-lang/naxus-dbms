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
    'select 1 as constant, u.id, (u.n / 2) as half from units as u',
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
        r = query(f,'select count(*) as total, sum(n), min(n), max(n), avg(n) from units where zone=4')
        assert [c['type'] for c in r['columns']] == ['BIGINT','BIGINT','INTEGER','INTEGER','NUMERIC']
        assert r['columns'][0]['name']=='total' and r['rows'][0][:2]==['2','2147483648']
        assert query(f,'select sum(n) from units where id>=-1')['rows']==[['-2147483643']]
        assert query(f,'select exists(select 1/0 from costs)')['rows']==[[True]]
        for name in ('units','costs','vacant'):
            pg.sql('drop table '+name)
        query(f,'create table having (join integer primary key, count integer, avg integer, left integer)')
        query(f,'insert into having values(1,2,3,4)')
        assert query(f,'select join,count,avg,left from having')['rows']==[[1,2,3,4]]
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


if __name__ == '__main__':
    with cluster() as pg:
        print('PostgreSQL', pg.sql('SHOW server_version'))
        for mode in ('debug','release'):
            with TemporaryDirectory() as tmp:
                compare(Database(ROOT/'out'/mode/'naxus-dbms',Path(tmp)/'db'),pg)
                print(mode,len(QUERIES),'common queries, indexed and unindexed, types and rejections OK')
