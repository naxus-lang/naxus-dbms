"""Recount the earlier diagnostic run. Its head interval includes close()."""
import json
from statistics import mean

from tools.profiling.article_delta_profile import OUT as PRIOR, PHASES, OPS
from tools.reporting.report_article_sync import OUT, p99, write, require


def history():
    positions=[1+PHASES.index(role) for role in ("wal_sync","data_sync","head_sync","dir_sync")]
    for n in (1000000,10000000):
        for tag in ("rebuild","delta"):
            data=json.loads((PRIOR/f"profile-{n}-{tag}-5000.json").read_text())
            for i,op in enumerate(OPS[:3]):
                series=[[sum(sample[i][j] for j in positions) for sample in epoch["nx"]] for epoch in data]
                require([len(v) for v in series]==[4750,4750],"missing samples")
                for epoch,v in zip(("1","2","all"),[*series,series[0]+series[1]]):
                    yield dict(rows=n,version=tag,epoch=epoch,op=op,count=len(v),
                               mean_us=round(mean(v)/1000,3),p99_us=p99(v)/1000,
                               over_1ms=sum(x>1000000 for x in v),
                               seven_to_eight_ms=sum(7000000<=x<8000000 for x in v))


if __name__=="__main__":
    OUT.mkdir(parents=True,exist_ok=True)
    write(OUT/"history.csv",history())
