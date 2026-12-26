"""Build the SQL application without examples, article server, kv-bulk or a running database."""
from pathlib import Path
import json
import shutil
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.server.check_sql_tables import ADD, BINS
from tests.server.sql_fixture import ADMIN, Database, run
from tools.build.sql import ROOT


def compatibility(server, client, old_server):
    with TemporaryDirectory() as tmp:
        db = Database(server, tmp)
        db.init()
        with db.serve():
            args = [client, '-d', tmp, '--json']

            def call(sql, code=0):
                r = json.loads(run([*args, '-c', sql], ADMIN, code).stdout)
                assert r['v'] == 2 and r['ok'] == (code == 0), r
                return r

            call(BINS)
            call(ADD)
            assert call('select * from bins')['rows'] == [[1,7]]
            assert call('UPDATE bins SET qty=2', 1)['error']['code'] == 'UNSUPPORTED'
            if old_server:
                out = run(args, ADMIN+b'BEGIN; INSERT INTO bins VALUES(3,7); COMMIT;\n', 1)
                assert len(out.stdout.splitlines()) == 1
            assert call('select * from bins')['rows'] == [[1,7]]


def check(sdk, old=None):
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        for tree in ('engine', 'platform', 'sql'):
            shutil.copytree(ROOT/'src'/tree, project/'src'/tree,
                            ignore=shutil.ignore_patterns('row-policy.nx'))
        build = project/'tools/build/sql.py'
        build.parent.mkdir(parents=True)
        shutil.copyfile(ROOT/'tools/build/sql.py', build)
        sp.run([sys.executable, '-B', build, sdk.resolve()], cwd=project, check=True)
        script = project/'load.sql'
        script.write_text('''
            CREATE TABLE stock (units INTEGER, code INTEGER PRIMARY KEY);
            CREATE TABLE sold (code INTEGER PRIMARY KEY);
            INSERT INTO stock VALUES (8,1),(3,2);
            UPDATE stock SET units=units-1;
            DELETE FROM stock WHERE code=2;
            INSERT INTO sold VALUES (2);
            ALTER TABLE stock ADD COLUMN available INTEGER DEFAULT 1;
            ALTER TABLE stock ADD CONSTRAINT positive CHECK (units > 0);
            CREATE INDEX by_units ON stock(units);
            ALTER TABLE stock DROP COLUMN available;
        ''')
        for mode in ('debug','release'):
            exe = project/'out'/mode/'naxus-dbms'
            db = Database(exe, project/mode)
            db.init()
            with db.serve():
                assert db.cli(r'\dt')['rows'] == []
                run([*db.args,'--single-transaction','-f',script],ADMIN)
            with db.serve():
                assert db.cli('select * from stock')['rows'] == [[7,1]]
                assert db.cli('select code from stock where units=7')['indexId']==1
                assert db.cli('select * from sold')['rows'] == [[2]]
                joined = ('select s.code,count(*),count(t.code),avg(s.units) from stock s '
                          'left join sold t on t.code=s.code where s.code not in '
                          '(select code from sold) group by s.code having sum(s.units)>0')
                assert db.cli(joined)['rows']==[[1,'1','0','7.0000000000000000']]
                plan=db.cli('explain '+joined)['plan']['queries']
                assert plan[0]['join']=='LEFT' and plan[1]['kind']=='IN'
                assert db.cli(r'\dt')['generation']['seq'] == '1'
            if old:
                compatibility(exe,old,False)
                compatibility(old,exe,True)
            print(mode, 'standalone build, two tables and restart OK', 'v2 both directions OK' if old else '')


if __name__ == '__main__':
    check(Path(sys.argv[1]), Path(sys.argv[2]).resolve() if len(sys.argv)>2 else None)
