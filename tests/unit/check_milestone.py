"""Fast, offline tests for the per-milestone benchmark contract."""
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from benchmarks.milestone import commands, products
from benchmarks.reports.milestone import differences
from benchmarks.workloads.embedded import digest
from benchmarks.workloads.embedded_sql_model import MEASURES, OPS, SIZES, SQL
from benchmarks.workloads.server_sql import checkpoint, exchange


class Milestone(unittest.TestCase):
    def test_lost_final_response_is_identified_and_never_retried(self):
        from unittest.mock import patch
        from benchmarks.workloads.server_sql import group,encode
        for command in ("commit","rollback"):
            packets=list(map(encode,["begin",*["update t set n=0"]*4,command]))
            replies=[b'{"ok":true,"id":"1","v":5,"tx":"active"}']*5+[TimeoutError()]
            samples=[123]
            with patch("benchmarks.workloads.server_sql.exchange",side_effect=replies) as mock:
                with self.assertRaises(TimeoutError) as raised:
                    group(None,packets,samples)
            self.assertEqual([c.args[1] for c in mock.call_args_list],packets)
            self.assertEqual(samples,[123])
            self.assertIn(f"{command}4, completed=1, iteration=2",raised.exception.__notes__[0])

    def test_plan(self):
        root=Path("private")
        jobs=dict(commands(root,Path("sdk")))
        self.assertEqual(list(jobs),["published-kv","published-sql","build-kv","build-sql",
                                     "kv1","kv2","measured","reads","csv","embedded","restart","resources"])
        for part in ("kv1","kv2","measured","embedded","restart"):
            args=jobs[part]
            self.assertEqual(args[args.index("--rounds")+1],"8")
            if part in ("kv1","kv2","embedded"):
                self.assertIn("--postgres",args)
            if part in ("measured","embedded"):
                self.assertEqual(args[args.index("--samples")+1],"256")
        self.assertEqual(len(OPS),17)
        self.assertEqual(SIZES,(256,4096))

    def test_server_only(self):
        from benchmarks.workloads.server_sql import server_order
        previous=Path("previous")
        jobs=dict(commands(Path("private"),Path("sdk"),previous))
        self.assertEqual(list(jobs),["build-sql","measured"])
        self.assertIn("--server-only",jobs["measured"])
        self.assertIn(previous/"current/out/release/naxus-dbms",jobs["measured"])
        self.assertEqual(server_order(0),("before","server"))
        self.assertEqual(server_order(1),server_order(0)[::-1])

    def test_quick_operations_and_writes(self):
        from benchmarks.workloads.embedded_sql_model import server_operations, writes_per_cycle
        self.assertEqual(server_operations(),OPS)
        self.assertEqual(writes_per_cycle(OPS),10)
        for op in OPS:
            ops=server_operations(op)
            if op in ("insert","delete"):
                self.assertEqual(ops,("insert","delete"))
                writes=2
            elif op in OPS[12:]:
                self.assertEqual(ops,OPS[12:])
                writes=6
            else:
                self.assertEqual(ops,(op,))
                writes=int(op in ("update","commit4"))
            self.assertEqual(writes_per_cycle(ops),writes)
        with self.assertRaises(ValueError):
            server_operations("other")

    def test_quick_initializes_disposable_stores_before_pair(self):
        from unittest.mock import patch
        from benchmarks.workloads.server_sql import prepare_pair
        paths=[]
        def init(db):
            self.assertFalse(db.path.exists())
            db.path.mkdir()
            paths.append((db.exe,db.path))
        with TemporaryDirectory() as temp, patch("benchmarks.workloads.server_sql.Database.init",init):
            prepare_pair(Path(temp),{"server":"new","before":"old"})
            self.assertEqual([exe for exe,_ in paths],["new","old"])
            self.assertNotEqual(paths[0][1],paths[1][1])
            self.assertFalse(any(p.exists() for _,p in paths))

    def test_quick_plan_and_report(self):
        from benchmarks.reports.server_pair import rows
        from benchmarks.workloads.embedded_sql_model import WARM
        jobs=dict(commands(Path("private"),Path("sdk"),Path("before"),"aggregate"))
        self.assertEqual(list(jobs),["build-sql","measured"])
        args=jobs["measured"]
        self.assertIn("--server-only",args)
        self.assertEqual(args[args.index("--quick")+1],"aggregate")
        self.assertEqual(args[args.index("--rounds")+1],"2")
        def run(ns):
            return dict(order=1,preview_errors=[],ns={"aggregate":[ns]*(WARM+256)})
        g={"before":[run(1000),run(1000)],"server":[run(900),run(900)]}
        report=list(rows({256:g},("aggregate",)))[1:]
        self.assertEqual(len(report),4)
        self.assertTrue(all(r[1]=="aggregate" and r[-2:]==[2,2] for r in report))

    def test_quick_balanced_rounds(self):
        from benchmarks.reports.server_pair import planned_rounds, rows
        from benchmarks.workloads.embedded_sql_model import ROUNDS, WARM
        with TemporaryDirectory() as temp:
            root=Path(temp)
            manifest=root/"inputs.json"
            manifest.write_text(json.dumps(dict(quick="aggregate")))
            self.assertEqual(planned_rounds(root,"aggregate"),2)
            self.assertEqual(planned_rounds(root,None),ROUNDS)
            for n in (2,4):
                manifest.write_text(json.dumps(dict(quick="aggregate",quick_rounds=n)))
                self.assertEqual(planned_rounds(root,"aggregate"),n)
                args=dict(commands(root,root,root,"aggregate",n))["measured"]
                self.assertEqual(args[args.index("--rounds")+1],str(n))
                with self.assertRaises(ValueError):
                    planned_rounds(root,"point")
            for n in (1,3,6,8):
                manifest.write_text(json.dumps(dict(quick="aggregate",quick_rounds=n)))
                with self.assertRaises(ValueError):
                    planned_rounds(root,"aggregate")
                with self.assertRaises(ValueError):
                    list(commands(root,root,root,"aggregate",n))
        def run(ns):
            return dict(order=1,preview_errors=[],ns={"aggregate":[ns]*(WARM+256)})
        g={"before":[run(1000)]*4,"server":[run(ns) for ns in (500,700,900,50000)]}
        result=list(rows({256:g},("aggregate",)))[1:]
        self.assertEqual(len(result),4)
        self.assertTrue(all(row[-2:]==[3,4] for row in result))
        self.assertEqual(next(row for row in result if row[2]=="p99_us")[4],.8)

    def test_quick_postgres_plan(self):
        from benchmarks.workloads.embedded_sql import selected_operations
        from benchmarks.workloads.embedded_sql_model import server_operations
        from benchmarks.workloads.server_sql import server_order
        for op in OPS:
            ops=server_operations(op)
            mask=selected_operations(ops).removeprefix("--operations=")
            self.assertEqual(tuple(k for k,v in zip(OPS,mask,strict=True) if v=="1"),ops)
            self.assertEqual(set(mask),{"0","1"})
        for entries in ((),("delete",),("insert",),("drop_table",),("aggregate","point")):
            with self.assertRaises(ValueError):
                selected_operations(entries)
        jobs=dict(commands(Path("private"),Path("sdk"),Path("before"),"aggregate",4,True))
        self.assertEqual(list(jobs),["build-sql","measured"])
        self.assertIn("--quick-postgres",jobs["measured"])
        with self.assertRaises(ValueError):
            list(commands(Path("private"),Path("sdk"),Path("before"),quick_postgres=True))
        self.assertEqual(server_order(0,True),("before","server","postgres"))
        self.assertEqual(server_order(1,True),server_order(0,True)[::-1])

    def test_quick_postgres_permutations(self):
        from itertools import permutations
        from benchmarks.reports.server_pair import planned_rounds
        from benchmarks.workloads.server_sql import server_order
        modes=("before","server","postgres")
        self.assertEqual([server_order(i,True,4) for i in range(4)],[modes,modes[::-1]]*2)
        orders=[server_order(i,True,6) for i in range(6)]
        self.assertEqual(set(orders),set(permutations(modes)))
        for i in range(0,6,2):
            self.assertEqual(orders[i],orders[i+1][::-1])
        for sequence in (orders[::2],orders[1::2]):
            for position in zip(*sequence,strict=True):
                self.assertEqual(set(position),set(modes))
        with TemporaryDirectory() as temp:
            root=Path(temp)
            args=dict(commands(root,root,root,"aggregate",6,True))["measured"]
            self.assertIn("--quick-postgres",args)
            self.assertEqual(args[args.index("--rounds")+1],"6")
            for pg in (True,False,1):
                (root/"inputs.json").write_text(json.dumps(dict(
                    quick="aggregate",quick_postgres=pg,quick_rounds=6)))
                if pg is True:
                    self.assertEqual(planned_rounds(root,"aggregate"),6)
                else:
                    with self.assertRaises(ValueError):
                        planned_rounds(root,"aggregate")

    def test_quick_postgres_results(self):
        from benchmarks.reports.server_pair import rows
        from benchmarks.workloads.embedded_sql_model import WARM
        def run(ns):
            return dict(order=1,ns={"aggregate":[ns]*(WARM+256),"preview":[ns]*(WARM+256)})
        group={"before":[run(2000)]*2,"server":[run(900),run(1300)],"postgres":[run(1000)]*2}
        ops=("aggregate","preview")
        def report():
            return list(rows({256:group},ops,postgres=True))[1:]
        self.assertEqual(len(report()),8)
        self.assertTrue(all(r[-3:-1]==[1,2] for r in report()))
        self.assertEqual(report()[1][3:5],[1,1.1])
        self.assertIn("参考",report()[-1][-1])
        group["server"][0]["preview_errors"]=[dict(index=0)]
        self.assertEqual(len(report()),4)
        self.assertTrue(all(r[1]=="aggregate" for r in report()))

    def test_quick_postgres_checkpoint(self):
        with TemporaryDirectory() as temp:
            root=Path(temp)
            meta=dict(quick="aggregate",quick_postgres=True,client="a",postgres="one")
            checkpoint(root,meta,False)
            (root/"blocks.jsonl").touch()
            for field,v in (("quick_postgres",False),("client","b"),("postgres","two"),("quick_permutations",True)):
                with self.assertRaisesRegex(ValueError,"changed input"):
                    checkpoint(root,dict(meta,**{field:v}),True)

    def test_quick_postgres_order_and_settings(self):
        from benchmarks.reports.server_sql import load_sql
        from benchmarks.workloads.embedded_sql_model import WARM
        from benchmarks.workloads.server_sql import server_order
        def save(name,data):
            (root/(name+".json")).write_text(json.dumps(data))
        meta=dict(sizes=SIZES,sql=SQL,operations=["aggregate"],quick="aggregate",quick_postgres=True,
                  postgres="one",client="a",warmup=WARM,measured=1,rounds=2,versions={"before":"a","server":"b"})
        settings=dict(fsync="on",synchronous_commit="on",full_page_writes="on",wal_sync_method="fsync",
                      max_parallel_workers_per_gather="0",listen_addresses="")
        with TemporaryDirectory() as temp:
            root=Path(temp)
            save("complete",dict(seconds=1))
            save("environment",meta)
            for rd in (1,2):
                for n in SIZES:
                    for pos,mode in enumerate(server_order(rd-1,True),1):
                        item=dict(mode=mode,round=rd,order=pos,rows=n,timed=True,checked=True,failures=0,
                                  retries=0,ns={"aggregate":[100]*(WARM+1)},settings=settings)
                        save(f"{rd:02}-{n}-{mode}",item)
            def read():
                return load_sql(root,server_only=True,quick="aggregate")[1]
            self.assertEqual([r["order"] for r in read()[256]["postgres"]],[3,1])
            path="01-256-postgres"
            data=json.loads((root/(path+".json")).read_text())
            for changed in (dict(order=2),dict(settings=dict(settings,fsync="off")),dict(retries=1)):
                save(path,dict(data,**changed))
                with self.assertRaises(AssertionError):
                    read()
            save(path,data)
            save("environment",dict(meta,quick_permutations=True))
            with self.assertRaises(ValueError):
                read()
            save("environment",dict(meta,rounds=6,quick_permutations=True))
            for rd in range(3,7):
                for n in SIZES:
                    for pos,mode in enumerate(server_order(rd-1,True,6),1):
                        save(f"{rd:02}-{n}-{mode}",dict(item,round=rd,order=pos,rows=n,mode=mode))
            self.assertEqual([r["order"] for r in read()[256]["server"]],[2,2,1,3,3,1])
            # A duplicated old position in a rotated round must be rejected.
            save("03-256-server",dict(item,mode="server",round=3,order=2,rows=256))
            with self.assertRaises(AssertionError):
                read()
            save("environment",dict(meta,client=""))
            with self.assertRaises(ValueError):
                read()

    def test_quick_separate_from_full(self):
        from benchmarks.reports.server_sql import load_sql
        with TemporaryDirectory() as temp:
            root=Path(temp)
            (root/"complete.json").write_text(json.dumps({"seconds":1}))
            (root/"environment.json").write_text(json.dumps({"quick":"aggregate"}))
            for opts in ({},{"server_only":True},{"server_only":True,"quick":"update"}):
                with self.assertRaisesRegex(ValueError,"quick and full"):
                    load_sql(root,**opts)

    def test_server_comparison_requires_complete_pairs(self):
        from benchmarks.reports.server_pair import rows
        from benchmarks.workloads.embedded_sql_model import WARM
        def run(ns):
            return dict(order=1,preview_errors=[],ns={op:[ns]*(WARM+4) for op in OPS})
        group={"before":[run(1000),run(1000)],"server":[run(500),run(1000)]}
        lines=list(rows({256:group}))[1:]
        self.assertEqual(len(lines),len(OPS)*len(MEASURES))
        self.assertEqual([r[-2] for r in lines],[1]*len(lines))
        self.assertEqual([r[5] for r in lines[:4]],[1.5,0.75,0.75,0.75])
        group["before"][1]["preview_errors"]=[dict(index=0)]
        group["before"][1]["ns"]["preview"]=[]
        lines=list(rows({256:group}))[1:]
        self.assertEqual(len(lines),(len(OPS)-1)*len(MEASURES))
        self.assertNotIn("preview",{r[1] for r in lines})

    def test_checkpoint_real_sql_inputs(self):
        with TemporaryDirectory() as temp:
            root=Path(temp)
            meta=dict(sizes=SIZES,operations=OPS,sql=SQL,versions={"server":"a"})
            checkpoint(root,meta,False)
            (root/"blocks.jsonl").touch()
            self.assertEqual(checkpoint(root,meta,True),{})
            for field in ("sizes","operations","sql"):
                with self.assertRaisesRegex(ValueError,"changed input: "+field):
                    checkpoint(root,dict(meta,**{field:meta[field][::-1]}),True)
            with self.assertRaisesRegex(ValueError,"changed input: versions"):
                checkpoint(root,dict(meta,versions={"server":"b"}),True)

    def test_checkpoint(self):
        with TemporaryDirectory() as temp:
            root=Path(temp)
            meta=dict(time="before",build_seconds=2,source_sha256={"file":"abc"},measured=256)
            self.assertFalse(checkpoint(root,meta,False))
            path=root/"01-256-published.json"
            path.write_text("{}")
            block=dict(name=path.name,sha256=digest(path))
            log=root/"blocks.jsonl"
            line=json.dumps(block)+"\n"
            log.write_text(line)
            resumed=checkpoint(root,dict(meta,time="after",build_seconds=3),True)
            self.assertEqual(resumed,{path.name:block["sha256"]})
            for change in (dict(measured=1),dict(source_sha256={"file":"xyz"})):
                with self.assertRaises(ValueError):
                    checkpoint(root,dict(meta,**change),True)
            log.write_text(line*2)
            with self.assertRaises(ValueError):
                checkpoint(root,meta,True)
            log.write_text(line)
            path.write_text("changed")
            with self.assertRaises(ValueError):
                checkpoint(root,meta,True)
            path.write_text("{}")
            (root/"complete.json").touch()
            with self.assertRaises(ValueError):
                checkpoint(root,meta,True)

    def test_output_hash(self):
        with TemporaryDirectory() as temp:
            root=Path(temp)
            with self.assertRaises(ValueError):
                products(root,"measured")
            path=root/"measured/environment.json"
            path.parent.mkdir()
            path.write_text("a")
            previous=products(root,"measured")
            path.write_text("b")
            self.assertNotEqual(products(root,"measured"),previous)

    def test_partial_response_never_resent(self):
        for raw in (b"",b"\0\0",b"\0\0\0\2x"):
            stream=io.BytesIO(b"query"+raw)
            with self.assertRaises(ConnectionError):
                exchange(stream,b"query")
            self.assertEqual(stream.getvalue(),b"query"+raw)

    def test_changes_are_per_metric(self):
        def row(mode,value):
            return dict(family="SQL",rows=256,op="point",mode=mode,
                        values={k:value for k in MEASURES})
        rows=list(differences([row("server",10),row("memory",16)],[row("server",8)]))[1:]
        self.assertEqual(len(rows),8)
        self.assertEqual([x[-1] for x in rows if x[3]=="server"],["悪化","改善","改善","改善"])
        self.assertTrue(all(x[-1]=="欠測" and x[-2] is None for x in rows if x[3]=="memory"))


if __name__=="__main__":
    unittest.main()
