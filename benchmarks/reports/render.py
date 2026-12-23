"""Generate Markdown from validated raw measurements using only the standard library."""
import argparse
import json
from pathlib import Path
import re
from statistics import median

LABELS = {"pg": "PostgreSQL", "mysql": "MySQL", "oracle": "Oracle Free",
          "clickhouse": "ClickHouse", "duckdb": "DuckDB", "naxus": "Naxus"}
CASES = {"point": "主キー", "range": "範囲 1,000 件", "rare": "公開 100 件",
         "common": "非公開 99,900 件", "group": "全件 GROUP BY", "commit": "更新と確定",
         "default": "既定", "scan": "全表走査指定", "index": "索引指定"}
TITLES = {"run": "更新と検索", "verify": "再読込の照合",
          "analytics": "集計", "internal": "集計の応答時間と内部時間"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_samples(info, cases, rounds, internal=False):
    raw, summary = ("internal_ns", "internal_median_ms") if internal else ("samples_ns", "median_ms")
    require(set(info[raw]) == set(info[summary]) == set(cases), "測定項目の不一致")
    for key, values in info[raw].items():
        require(len(values) == rounds and all(type(ns) is int and ns > 0 for ns in values),
                f"{key} の測定値に欠損または異常があります")
        require(median(values) / 1e6 == info[summary][key], f"{key} の中央値が一致しません")


def validate(data):
    require(data["schema"] == 1 and data["dataset"] == "articles-v1" and data["rows"] == 100000,
            "未対応の形式またはデータセットです")
    mode = data["mode"]
    require(mode in TITLES and re.fullmatch(r"art_[0-9a-f]{10}", data["table"]), "不正な試験名")
    analytic = mode in ("analytics", "internal")
    required = {"pg", "mysql", "oracle"}
    if analytic:
        required.update(("clickhouse", "duckdb"))
    require(required <= set(data["engines"]), "対象 DB が不足しています")
    cases = ("range", "rare", "common", "group") if analytic else ("point", "range", "rare", "common", "commit")
    if analytic:
        require(set(data["queries"]) == set(cases), "集計 SQL が不足しています")
    expected_counts = {"run": (2, 9), "verify": (0, 0), "analytics": (2, 10), "internal": (2, 10)}
    require((data["warmup"], data["rounds"]) == expected_counts[mode], "予熱または反復数が不正です")
    for name, info in data["engines"].items():
        if mode != "run":
            require(info["verified_rows"] == data["rows"], f"{name} の照合件数が不正です")
        else:
            known = {"pg": "55P03", "mysql": 3572, "oracle": 54}
            require("nowait" in info and (name not in known or info["nowait"] == known[name]),
                    f"{name} の競合結果が一致しません")
        if mode == "verify":
            continue
        validate_samples(info, cases, data["rounds"])
        if mode == "internal":
            require(info["internal_method"], "内部測定法がありません")
            validate_samples(info, cases, data["rounds"], internal=True)
    if mode == "run":
        for key in ("rare", "common"):
            validate_samples(data["mysql_control"][key], ("default", "scan", "index"), data["rounds"])


def compatible(before, after):
    for key in ("schema", "dataset", "mode", "rows", "warmup", "rounds", "platform", "python", "drivers"):
        require(before[key] == after[key], f"比較条件が異なります（{key}）")
    require(before["mode"] != "verify", "照合だけの結果には比較できる時間がありません")
    require(list(before["engines"]) == list(after["engines"]), "比較対象の DB または実行順が異なります")
    for name, info in before["engines"].items():
        other = after["engines"][name]
        require(info.get("internal_method") == other.get("internal_method"), f"{name} の内部計測法が異なります")
        def settings(item):
            return {k: v for k, v in item["settings"].items() if k != "reused_table"}
        require(settings(info) == settings(other), f"{name} の版または設定が異なります")
    def queries(data):
        return {k: sql.replace(data["table"], "ARTICLES") for k, sql in data.get("queries", {}).items()}
    require(queries(before) == queries(after), "比較する SQL が異なります")


def render(data, baseline=None):
    validate(data)
    mode = data["mode"]
    lines = [f"# DBMS 測定結果　{TITLES[mode]}", "",
             f"対象は `{data['table']}` の {data['rows']:,} 件です。"]
    if baseline is not None:
        validate(baseline)
        compatible(baseline, data)
        lines += [f"基準表は `{baseline['table']}` です。差は今回から基準を引いた値で、正の値は所要時間の増加を示します。"]
    if mode != "verify":
        lines += [f"予熱 {data['warmup']} 回後の {data['rounds']} 回の中央値を ms で示します。"]
    lines += ["", "| 製品 | 版 | 確認結果 |", "|---|---|---|"]
    for name, info in data["engines"].items():
        cfg = info["settings"]
        version = cfg.get("version", cfg.get("server_version", "")).splitlines()[-1]
        result = f"競合 {info['nowait']} を確認" if mode == "run" else f"{info['verified_rows']:,} 件一致"
        lines.append(f"| {LABELS.get(name, name)} | {version} | {result} |")
    if mode == "verify":
        return "\n".join(lines) + "\n"

    def section(title, values, reference=None):
        lines.extend(["", "## " + title, ""])
        if reference is None:
            keys = list(next(iter(values.values())))
            lines.append("| 対象 | " + " | ".join(CASES[k] for k in keys) + " |")
            lines.append("|---|" + "---:|" * len(keys))
            for label, row in values.items():
                lines.append(f"| {label} | " + " | ".join(f"{row[k]:.4f}" for k in keys) + " |")
        else:
            lines.extend(["| 対象 | 操作 | 基準 | 今回 | 差（ms） | 変化率 |", "|---|---|---:|---:|---:|---:|"])
            for label, row in values.items():
                for key, ms in row.items():
                    old = reference[label][key]
                    lines.append(f"| {label} | {CASES[key]} | {old:.4f} | {ms:.4f} | "
                                 f"{ms-old:+.4f} | {(ms/old-1)*100:+.1f}% |")

    def matrix(record):
        fields = ["median_ms"] + (["internal_median_ms"] if mode == "internal" else [])
        for field in fields:
            yield {LABELS.get(n, n): info[field] for n, info in record["engines"].items()}
        if mode == "run":
            yield {CASES[k]: info["median_ms"] for k, info in record["mysql_control"].items()}

    titles = ["クライアント側の応答時間", "DB 内部の経過時間" if mode == "internal" else "MySQL の索引指定"]
    refs = list(matrix(baseline)) if baseline else [None, None]
    for title, values, ref in zip(titles, matrix(data), refs):
        section(title, values, ref)
    if mode != "run":
        lines += ["", "DuckDB は組み込み実行で、他の 4 製品の応答時間には通信を含みます。"]
    if mode == "internal":
        lines += ["内部時間と応答時間は別走行です。両者の差を通信時間として扱えません。", ""]
        for name, info in data["engines"].items():
            lines.append(f"- {LABELS.get(name, name)} は `{info['internal_method']}` を使用しました。")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("result", type=Path)
    parser.add_argument("--baseline", type=Path)
    args = parser.parse_args()
    try:
        result = json.loads(args.result.read_text())
        reference = json.loads(args.baseline.read_text()) if args.baseline else None
        print(render(result, reference), end="")
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        parser.error(str(error))
