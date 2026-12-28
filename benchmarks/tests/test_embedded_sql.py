"""Offline checks for percentile selection, gating, and the row oracle."""
from copy import deepcopy
import unittest

from workloads.embedded_sql_model import (
    MODES, OPS, POINTS, ROUNDS, SAMPLES, SIZES, SQL, WARM, gate, setup, stats, summarize, verify)


class EmbeddedSQL(unittest.TestCase):
    def test_latency(self):
        result=stats([1000*x for x in range(256,0,-1)])
        self.assertEqual([result[f"p{x}_us"] for x in (50,95,99)],[128,244,254])
        self.assertAlmostEqual(result["ops_s"],1e6/128.5)
        for invalid in ([],[0],[9,-1]):
            with self.assertRaises(ValueError):
                stats(invalid)

    def test_no_offset_or_implied_adoption(self):
        r=stats([1000]*256)
        self.assertEqual(gate([r],[r])["status"],"speed_only")
        self.assertEqual(gate([r],[r],False)["status"],"reference_only")
        self.assertEqual(gate([r],[])["status"],"incomplete")
        for key in r:
            changed={**r,key:r[key]*(0.99 if key=="ops_s" else 1.01)}
            self.assertEqual(gate([changed],[r])["failed"],[key])
            mixed=gate([changed,r,r],[r]*3)
            self.assertEqual(mixed["passing_rounds"],2)
            self.assertEqual(mixed["status"],"variable")

    def test_warmup_scale_and_missing_run(self):
        runs=[]
        for n in SIZES:
            for m in MODES:
                for i in range(ROUNDS+1):
                    series={op:[9999999]*WARM+[1000]*SAMPLES for op in OPS}
                    if n==4096 and m=="persistent":
                        series["join"][-3:]=[3000]*3
                    runs.append(dict(rows=n,mode=m,round=i+1,timed=i<ROUNDS,ns=series,checked=True,
                                     failures=0,retries=0,points=dict.fromkeys(POINTS)))
        result=summarize(runs,ROUNDS,SAMPLES,MODES)
        self.assertEqual(result[256]["series"]["persistent"]["point"]["max_us"],1)
        self.assertEqual(result[256]["performance"]["join"]["status"],"speed_only")
        self.assertEqual(result[4096]["performance"]["join"]["failed"],["ops_s","p99_us"])
        self.assertEqual(result[4096]["performance"]["preview"]["status"],"reference_only")
        for samples,rounds in [(SAMPLES-1,ROUNDS),(SAMPLES,ROUNDS-1)]:
            short=[]
            for r in runs:
                if r["timed"] and r["round"]>rounds:
                    continue
                short.append(dict(r,ns={k:v[:WARM+samples] for k,v in r["ns"].items()},
                                  round=r["round"] if r["timed"] else rounds+1))
            reports=summarize(short,rounds,samples,MODES)
            for scale in SIZES:
                self.assertEqual(reports[scale]["performance"]["point"]["status"],"incomplete")
        with self.assertRaises(AssertionError):
            summarize(runs[:-1],ROUNDS,SAMPLES,MODES)
        runs[0]["failures"]=1
        with self.assertRaises(AssertionError):
            summarize(runs,ROUNDS,SAMPLES,MODES)

    def test_final_oracle_rejects_loss_duplication_and_extra_rows(self):
        self.assertEqual(len(SQL),len(OPS)+2)
        for n in SIZES:
            self.assertLessEqual(max(len(x.encode()) for x in setup(n)),8192)
        # One update to key zero and four distinct increments committed.
        data=[[i,15-i,i+int(i==0)+int(i<4)] for i in range(16)]
        good=[dict(ok=True,rows=data),dict(ok=True,rows=[["items"]])]
        self.assertEqual(verify(good,"postgres",16,1,False),data)
        for bad in (data[:-1],data+data[:1],deepcopy(data)):
            if len(bad)==16:
                bad[0][2]+=1
            with self.assertRaises(AssertionError):
                verify([dict(ok=True,rows=bad),good[1]],"postgres",16,1,False)
