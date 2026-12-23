"""Validate complete, comparable blocks before summarising the workload labs."""
from statistics import median, quantiles

from reports.render import require
from workloads.mixed import BLOCK, CASES, ENGINES, N, ROUNDS
from workloads import writecost as cost


def latency(blocks, count):
    for b in blocks:
        require(len(b["latency_ns"]) == count and min(b["latency_ns"]) > 0,
                "応答時間の標本が不正です")
        require(b["elapsed_ns"] >= sum(b["latency_ns"]), "ブロック経過時間が不正です")
    values = [x for b in blocks for x in b["latency_ns"]]
    return (median(b["elapsed_ns"] for b in blocks)/1e6, median(values)/1e6,
            quantiles(values, n=100, method="inclusive")[98]/1e6)


def mixed(data):
    require(set(data["engines"]) == set(ENGINES) and data["rounds"] == ROUNDS, "比較条件が不足しています")
    require(data["rows"] == N and data["warmup"] == 1, "行数または予熱の条件が一致しません")
    expected = sum(BLOCK*(100-r)//100 for r, _ in CASES)*(ROUNDS+1)
    require(data["commits_per_layout"] == expected, "更新件数が不正です")
    lines = ["| 読取率 | 負荷 | 配置 | 1 周 (ms) | p50 (ms) | p99 (ms) |", "|---:|---|---|---:|---:|---:|"]
    for ratio, shape in CASES:
        for name in ENGINES:
            e = data["engines"][name]
            require(e["before"] == e["after"] == N, "全行照合が不足しています")
            samples = e["samples"][f"{ratio}_{shape}"]
            require(len(samples) == ROUNDS, "測定周回が不足しています")
            total, mid, tail = latency(samples, 6 if shape == "analytics" else BLOCK)
            lines.append(f"| {ratio}% | {shape} | {name} | {total:.3f} | {mid:.4f} | {tail:.4f} |")
    return lines


def writecost(data):
    require(set(data["engines"]) == set(cost.ENGINES) and data["rounds"] == cost.ROUNDS, "比較条件が不足しています")
    require(data["warmup"] == 1, "予熱の条件が一致しません")
    require((data["rows"], data["width"], data["count"]) == (cost.N, cost.WIDTH, cost.COUNT), "更新条件が一致しません")
    lines = ["| 製品 | 確定単位 | 更新件/秒 | 確定 p99 ms | 1 件 µs | 64 件 µs | 書込倍率 | ログ倍率 |",
             "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for name, e in data["engines"].items():
        require(e["before"] == e["after"] == cost.N, "全行検算が不足しています")
        for batch in cost.BATCHES:
            blocks = e["samples"][str(batch)]
            require(len(blocks) == cost.ROUNDS, "標本数が不正です")
            _, _, p99 = latency(blocks, cost.COUNT//batch)
            for b in blocks:
                require(len(b["get_ns"]) == cost.GETS and len(b["range_ns"]) == cost.RANGES
                        and min(b["get_ns"]+b["range_ns"]) > 0, "読取標本が不正です")
                require(min(b["counters"]["log"], b["io_bytes"], b["capacity"]) > 0, "統計が不足しています")
                if name == "rocks":
                    require(b["counters"]["syncs"] == cost.COUNT//batch, "WAL 同期回数が一致しません")
            rate = median(cost.COUNT*1e9/b["elapsed_ns"] for b in blocks)
            point, span = [median(ns for b in blocks for ns in b[k])/1000 for k in ("get_ns", "range_ns")]
            total = cost.COUNT * cost.WIDTH * cost.ROUNDS
            io = sum(b["io_bytes"] for b in blocks)/total
            log = sum(b["counters"]["log"] for b in blocks)/total
            lines.append(f"| {name} | {batch} | {rate:,.0f} | {p99:.3f} | {point:.2f} | {span:.2f} | {io:.2f} | {log:.2f} |")
    return lines
