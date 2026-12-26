"""DDL, indexes, final-state constraints and cross-version enforcement."""
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.server.sql_fixture import Database, ADMIN, WRITE, READ
from tests.server.check_sql_alter import sql, inspect
from tools.build.sql import ROOT


def check(db):
    db.init()
    with db.serve(), db.api(ADMIN) as f, db.api(WRITE) as writer:
        def q(stmt, code=None, version=4):
            return sql(f, stmt, code, version)

        q('create table stock (v integer, id integer primary key, p integer)')
        q('insert into stock values(4,1,1),(4,2,2),(null,3,null),(null,4,null)')
        query = 'select id from stock where v=4'
        assert q(query)['rows']==[[1],[2]]
        sql(writer,'create index iv on stock(v)','PERMISSION_DENIED')
        q('create index iv on stock(v)')
        q('create index iv on stock(p)','DUPLICATE_INDEX')
        assert q(query)['indexId']==1 and q(query)['rows']==[[1],[2]]
        q('alter table stock drop column v','DEPENDENT_OBJECTS')
        q('alter table stock add constraint u unique(v)','DUPLICATE_KEY')
        q('alter table stock add constraint ck check(v<3)','CHECK_FAILED')
        q('update stock set v=-4 where id=2')
        q('alter table stock add constraint u unique(v)')
        q('alter table stock add constraint ck check(v + id >= -2)')
        q('drop index u','DEPENDENT_OBJECTS')
        q('insert into stock values(5,5,1),(-9,6,2)','CHECK_FAILED')
        q('insert into stock values(4,5,1)','DUPLICATE_KEY',2)
        q('update stock set v=4','DUPLICATE_KEY',3)
        q('update stock set v=v')
        assert q(query)['rows']==[[1]]
        q('alter table stock drop constraint ck')
        q('update stock set v=-v')
        assert q(query)['rows']==[[2]]
        q('create table parent (pk integer primary key)')
        q('insert into parent values (1)')
        fk='alter table stock add constraint fk foreign key (p) references parent(pk) on delete restrict'
        q(fk,'FOREIGN_KEY')
        q('insert into parent values (2)')
        q(fk)
        q('drop table parent','DEPENDENT_OBJECTS')
        q('delete from parent where pk=1','FOREIGN_KEY')
        q('update stock set p=7 where id=4','FOREIGN_KEY')
        q('alter table stock drop column p','DEPENDENT_OBJECTS')
        q('alter table parent rename column pk to number')
        q('alter table stock rename column v to amount')
        q('alter table stock add constraint ck check(amount >= -4)')
        q('alter table stock rename to bins')
        query='select id from bins where amount=4'
        q('begin')
        q('drop index iv')
        assert q(query)['indexId']==2
        q('alter table bins drop constraint u')
        assert 'indexId' not in q(query)
        q('delete from bins')
        q('delete from parent')
        q('rollback')
        assert q(query)['indexId']==1
        q('begin')
        q('insert into parent values(5)')
        q('insert into bins values(5,6,5)')
        q('commit')
        q('begin')
        q('drop table bins')
        q('drop table parent')
        assert inspect(f)['rows']==[]
        q('rollback')
    with db.serve(), db.api(ADMIN) as f:
        assert q(query)['rows']==[[2]]
        q('delete from parent','FOREIGN_KEY')
        q('update bins set amount=-10 where id=4','CHECK_FAILED')
        q('alter table bins drop constraint fk')
        q('drop table parent')
        q('alter table bins drop constraint u')
        q('drop index iv')
        q('alter table bins drop column amount','DEPENDENT_OBJECTS')
        q('alter table bins drop constraint ck')
        q('alter table bins drop column amount')
        q('create index ip on bins(p)')
        assert q('select * from bins where p=5')['indexId']==3
        q('drop table bins')
        q('create table t (id integer primary key, p integer)')
        q('alter table t add constraint self foreign key(p) references t(id)')
        q('insert into t values(1,2),(2,null)')
        q('delete from t where id=2','FOREIGN_KEY')
        q('delete from t')
        q('drop table t')
    with db.serve():
        assert db.cli(r'\dt')['rows']==[]


if __name__=='__main__':
    for mode in ('debug','release'):
        with TemporaryDirectory() as tmp:
            check(Database(ROOT/'out'/mode/'naxus-dbms', Path(tmp)/'db'))
            print(mode,'index equality, unique swaps, FK, CHECK, dependencies OK')
