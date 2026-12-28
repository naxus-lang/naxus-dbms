"""The common SQL workload, independent row oracle and operation-level gates."""
from math import ceil
from statistics import median

MODES = ("persistent", "temporary", "memory", "postgres")
SIZES = (256, 4096)
WARM, SAMPLES, ROUNDS = 16, 256, 8
OPS = ("point", "absent", "secondary", "range16", "aggregate", "join",
       "update", "insert", "delete", "commit4", "rollback4", "preview",
       "create_table", "add_column", "create_index", "drop_index", "drop_table")
POINTS = ("loaded", *OPS[:12], "ddl")
MEASURES = ("ops_s", "p50_us", "p95_us", "p99_us")
POINT = "select k,v from items where k=$1"
UPDATE = "update items set v=v+1 where k=$1 returning k,v"
SQL = (
    POINT, POINT, "select k,v from items where tag=$1",
    "select k,v from items where k>=$1 and k<=$2",
    "select count(*),sum(v) from items",
    "select a.k,b.v from items a join items b on a.tag=b.k where a.k=$1",
    UPDATE, "insert into items values($1,$1,5) returning k,v",
    "delete from items where k=$1 returning k,v", UPDATE, UPDATE, UPDATE,
    "create table scratch(k integer primary key,v integer)",
    "alter table scratch add column extra integer default 7",
    "create index scratch_v on scratch(v)",
    "drop index scratch_v", "drop table scratch",
    "insert into scratch values "+",".join(f"({i},{i})" for i in range(16)),
    "select k,tag,v from items where k>=$1 and k<$2",
)


def setup(n):
    yield "create table items(k integer primary key,tag integer not null,v integer not null)"
    for start in range(0,n,256):
        yield "insert into items values "+",".join(
            f"({k},{n-1-k},{k%97})" for k in range(start,min(n,start+256)))
    yield "create index by_tag on items(tag)"


def rows(reply):
    assert reply["ok"],reply
    return sorted([int(x) for x in row] for row in reply["rows"])


def quick_counts(postgres):
    return (2,4,6) if postgres else (2,4)


def server_operations(quick=None):
    if quick is None:
        return OPS
    if quick not in OPS:
        raise ValueError(f"unknown operation: {quick}")
    # Delete needs the inserted keys. The DDL cycle restores the catalog.
    if quick in ("insert","delete"):
        return ("insert","delete")
    if quick in OPS[12:]:
        return OPS[12:]
    return (quick,)


def writes_per_cycle(operations):
    # DDL creates a table, fills it, changes the column and indexes, then drops it.
    return sum(op in operations for op in ("update","insert","delete","commit4")) + (6 if "create_table" in operations else 0)


def verify(replies, mode, n, count, timed, *, preview_count=None, operations=OPS):
    # Validate every timed result, not just a checksum of the last timed call.
    offset = len(list(setup(n)))
    values = [i%97 for i in range(n)]
    pg = mode=="postgres"
    replies = iter(replies)
    total = sum(values)
    if preview_count is not None:
        assert mode=="server" and 0<=preview_count<=count
    for op in OPS[:12]:
        if op not in operations:
            continue
        length=preview_count if op=="preview" and preview_count is not None else count
        for i in range(length):
            k = i*73%n
            if op=="secondary":
                k=n-1-k
            if op=="range16":
                start = i*73%(n-15)
                expected = [[j,values[j]] for j in range(start,start+16)]
            elif op=="aggregate":
                expected = [[n,total]]
            elif op=="absent":
                expected = []
            elif op=="join":
                expected = [[k,values[n-1-k]]]
            elif op in ("insert","delete"):
                expected = [[n+i,5]]
            elif op in ("commit4","rollback4"):
                for j in range(4):
                    key=(k+j)%n
                    if timed:
                        r=next(replies)
                        assert rows(r)==[[key,values[key]+1]],(op,i,r)
                        if not pg:
                            assert (r["tx"],r["outcome"],r["affected"])==("active","pending",1)
                    if op=="commit4":
                        values[key]+=1
                if timed and not pg:
                    end=next(replies)
                    assert end["ok"] and end["tx"]=="idle" and end["command"]==op[:-1].upper()
                    if op=="commit4":
                        assert end["outcome"]=="committed"
                continue
            elif op=="preview":
                if timed:
                    trial=next(replies)
                    if pg:
                        results=[trial,next(replies)]
                    else:
                        assert trial["ok"] and trial["outcome"]=="discarded"
                        assert trial["details"]["changedCells"]==1
                        line,=trial["details"]["rows"]["items"]
                        cell,=line["columns"]
                        assert (line["primaryKey"],cell["before"],cell["after"])==(k,values[k],values[k]+1)
                        results=trial["results"]
                    assert [rows(x) for x in results]==[[[k,values[k]+1]]]*2
                continue
            else:
                if op=="update":
                    values[k]+=1
                expected=[[k,values[k]]]
            if timed:
                result=next(replies)
                assert rows(result)==expected,(op,i,result)
                if not pg and op in ("insert","update","delete"):
                    assert result["affected"]==1 and result["outcome"]=="committed"
    expected=[[k,n-1-k,v] for k,v in enumerate(values)]
    actual=[]
    for _ in range(0,n+count,512):
        actual.extend(rows(next(replies)))
    assert actual==expected
    tables=next(replies)
    assert tables["ok"] and tables["rows"]==([["items"]] if pg else [[1,"items"]]),tables
    if not pg:
        # update/insert/delete/commit plus five DDL and one fill per cycle.
        assert int(tables["generation"]["seq"])==offset+writes_per_cycle(operations)*count,tables
    assert next(replies,None) is None
    return expected


def stats(samples):
    data=sorted(samples)
    if not data or min(data)<=0:
        raise ValueError("missing or invalid latency")
    result={f"p{p}_us":data[ceil(len(data)*p/100)-1]/1000 for p in (50,95,99)}
    result["ops_s"]=len(data)*1e9/sum(data)
    return result


def gate(results, control, comparable=True, complete=True):
    if not comparable:
        return {"status":"reference_only"}
    if not complete or not results or len(results)!=len(control):
        return {"status":"incomplete"}
    ratios={key:median(x[key] for x in results)/median(x[key] for x in control)
            for key in MEASURES}
    def passed(key, ratio):
        return ratio>=1 if key=="ops_s" else ratio<=1
    failed=[k for k in MEASURES if not passed(k,ratios[k])]
    wins=sum(all(passed(k,a[k]/b[k]) for k in MEASURES)
             for a,b in zip(results,control,strict=True))
    # A favourable speed result does not establish resource/recovery parity.
    status="below" if failed else ("variable" if wins<len(control) else "speed_only")
    return dict(status=status,nx_over_pg=ratios,failed=failed,passing_rounds=wins)


def summarize(runs,rounds,samples,modes):
    summary={}
    for n in SIZES:
        series={}
        for mode in modes:
            group=sorted((r for r in runs if r["mode"]==mode and r["rows"]==n),
                         key=lambda r:r["round"])
            assert [x["round"] for x in group]==list(range(1,rounds+2))
            assert all(x["checked"] and not x["failures"] and not x["retries"] for x in group)
            assert all(x["timed"] for x in group[:-1]) and not group[-1]["timed"]
            assert tuple(group[-1]["points"])==POINTS
            entries={}
            for op in OPS:
                data=[r["ns"][op][WARM:] for r in group[:-1]]
                assert all(len(block)==samples for block in data)
                raw=list(map(stats,data))
                entries[op]=dict(median={k:median(x[k] for x in raw) for k in MEASURES},
                                 rounds=raw,max_us=max(map(max,data))/1000)
            series[mode]=entries
        checks={}
        for op in OPS:
            pg=series.get("postgres",{}).get(op,{}).get("rounds",[])
            checks[op]=gate(series["persistent"][op]["rounds"],pg,op!="preview",
                            samples>=SAMPLES and rounds>=ROUNDS)
        summary[n]=dict(series=series,performance=checks)
    return summary
