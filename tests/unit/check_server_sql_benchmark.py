"""Offline checks for cross-mode SQL timing and failure accounting."""
import json
import struct
import unittest
from unittest.mock import patch

from benchmarks.reports.server_sql import compare, preview_failures, validate
from benchmarks.workloads.embedded_sql_model import OPS, ROUNDS, SAMPLES, WARM
from benchmarks.workloads.server_sql import decoded, encode, group, literal, suite


class ServerTiming(unittest.TestCase):
    def test_adjacent_order_and_rotation(self):
        both=[]
        for i in range(0,ROUNDS,2):
            modes=suite(i)
            self.assertEqual(suite(i+1),modes[::-1])
            self.assertEqual(sorted(modes),sorted({"server","published","persistent","postgres","memory","temporary"}))
            self.assertEqual(modes.index("published")+1,modes.index("server"))
            both.extend((modes[0],suite(i+1)[0]))
        self.assertTrue({"published","server","persistent","postgres"}.issubset(both))

    def test_literal_request(self):
        body=encode(literal(3,2,17))
        self.assertEqual(struct.unpack("!I",body[:4])[0],len(body)-4)
        self.assertEqual(json.loads(body[4:]),dict(v=5,id="1",op="execute",
                         sql="select k,v from items where k>=2 and k<=17"))
        self.assertEqual(literal(7,53),"insert into items values(53,53,5) returning k,v")
        with self.assertRaises(AssertionError):
            literal(0,"1")

    def test_no_commit_after_failed_change(self):
        start=b'{"v":5,"id":"1","ok":true,"tx":"active"}'
        failed=b'{"v":5,"id":"1","ok":false,"tx":"failed"}'
        with patch("benchmarks.workloads.server_sql.exchange",side_effect=[start,failed]) as tx:
            with self.assertRaises(AssertionError):
                group(None,["begin","change","commit"],[])
            self.assertEqual(tx.call_count,2)

    def test_group_checks_each_response_and_preserves_bytes(self):
        fixtures=[dict(v=5,id="1",ok=True,tx="active")]
        for i in range(4):
            fixtures.append(dict(v=5,id="1",ok=True,tx="active",rows=[[i,i+1]],affected=1,outcome="pending"))
        fixtures.append(dict(v=5,id="1",ok=True,tx="idle",outcome="committed",command="COMMIT"))
        replies=[json.dumps(x).encode()for x in fixtures]
        events=[]
        def send(_,packet):
            events.append(("send",packet))
            return replies[packet]
        def check(wire):
            events.append(("check",replies.index(wire)))
            return json.loads(wire)
        def tick(_):
            events.append(("tick",None))
            return len(events)
        times=[]
        with patch("benchmarks.workloads.server_sql.exchange",send), \
                patch("benchmarks.workloads.server_sql.checked",check), \
                patch("benchmarks.workloads.server_sql.clock_gettime_ns",tick):
            actual=group(None,list(range(6)),times)
        self.assertEqual(events,[("tick",None)]+[(a,i)for i in range(5)for a in ("send","check")]+
                         [("send",5),("tick",None),("check",5)])
        self.assertEqual(times,[12])
        self.assertEqual(actual,replies[1:])
        self.assertEqual(list(decoded([fixtures[0],*actual])),fixtures)
        damaged=iter(decoded([actual[0],b'{"v":5,"id":"1","ok":false}']))
        self.assertEqual(next(damaged),fixtures[1])
        with self.assertRaises(AssertionError):
            next(damaged)

    def test_incomplete_preview_never_wins(self):
        def run(mode,i):
            return dict(mode=mode,round=i,order=1,ns={op:[1000]*(WARM+SAMPLES) for op in OPS})
        data={m:[run(m,i) for i in range(1,ROUNDS+1)] for m in ("server","published","postgres")}
        row=data["server"][0]
        row["preview_errors"]=[dict(index=3,elapsed=10,error="timed out")]
        row["ns"]["preview"]=row["ns"]["preview"][:3]
        validate(row,"server",1,OPS,SAMPLES)
        self.assertEqual(len(list(preview_failures({256:data}))),2)
        results=list(compare("SQL",256,"preview",data))
        self.assertEqual([r["mode"] for r in results],["published","postgres"])
        self.assertTrue(all(r["comparison"]["status"]=="reference_only" for r in results))
        earlier=list(compare("SQL",256,"point",data))[0]
        self.assertEqual(earlier["comparison"]["status"],"speed_only")
        self.assertEqual(earlier["vs_published"]["p99_us"]["ratio"],1)
        row["ns"]["point"].pop()
        with self.assertRaises(AssertionError):
            validate(row,"server",1,OPS,SAMPLES)


if __name__=="__main__":
    unittest.main()
