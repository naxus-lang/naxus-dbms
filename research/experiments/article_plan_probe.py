"""Count payload fetches and index cache hits in a pinned NXA snapshot."""
from pathlib import Path
from tempfile import TemporaryDirectory

from benchmarks.workloads.article_regression import Native, load_native, request, require
from tools.reporting.report_article_soak import write
from benchmarks.workloads.article_index_bench import DEST


def main():
    records = []
    with TemporaryDirectory() as tmp:
        nx = Native(Path(tmp))
        load_native(nx,100000)
        for state, minimum in ((1,0),(1,80),(0,95),(2,90)):
            q = (1001,3000,state,minimum)
            hints = (0,0,2,1)
            _, data, log = nx.view(b"".join(request(h,*q) for h in hints))
            plans = [x for x in log if "plan" in x]
            ios = [x for x in log if x.get("mode")==5]
            require(len(plans)==len(ios)==4 and data==data[:len(data)//4]*4,"plan mismatch")
            for i,(plan,io) in enumerate(zip(plans,ios)):
                require(plan["bodies"]==(100000 if hints[i]==1 else io["rows"]),plan)
                records.append(dict(state=state,minimum=minimum,order=i+1,plan=plan["plan"],
                                    visited=plan["visited"],bodies=plan["bodies"],rows=io["rows"],
                                    hits=io["hits"],misses=io["misses"],preads=io["preads"]))
            require(ios[1]["hits"]>0 and ios[1]["misses"]==0,ios[1])
            if state==1:
                require(plans[0]["visited"]<=2 and plans[2]["visited"]==2000,plans)
    DEST.mkdir(exist_ok=True,parents=True)
    write(DEST/"plans.csv",records)


if __name__=="__main__":
    main()
