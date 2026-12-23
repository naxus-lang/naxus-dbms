"""Timestamp Docker progress on the host and summarize only complete paired rounds."""
import json
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
import time

from reports.render import LABELS, require, validate_samples
from workloads.writers import summarize


def excluded_rounds(marks, warmup, rounds):
    require([m[0] for m in marks] == list(range(-warmup, rounds+1)), "周回の時刻が不足しています")
    excluded = []
    for start, end in zip(marks, marks[1:]):
        i = start[0]
        wall, mono, guest = [b-a for a, b in zip(start[1:], end[1:])]
        if min(wall, mono, guest) <= 0 or max(abs(wall-mono), abs(guest-mono)) > 1_000_000_000:
            excluded.append(i)
    return excluded


def render(data):
    rounds = data["rounds"]
    skipped = excluded_rounds(data["marks_ns"], data["warmup"], rounds)
    usable = [i for i in range(rounds) if i not in skipped]
    lines = [f"# {data['mode']}（{data['rows']:,} 行）", "",
             f"採用した周回は {len(usable)} / {rounds} です。除外した周回（0 始まり、負は予熱）は {skipped} です。", ""]
    if not usable or (data["mode"] in ("writers", "mixed", "writecost") and skipped):
        return "\n".join(lines + ["時計の不連続を検出しました。再測定してください。"])
    if data["mode"] == "mixed":
        from reports.decisions import mixed
        return "\n".join(lines + mixed(data))
    if data["mode"] == "writecost":
        from reports.decisions import writecost
        return "\n".join(lines + writecost(data))
    if data["mode"] == "writers":
        lines += ["| 製品 | 条件 | 確定件数/秒 | p50 (ms) | p95 (ms) |", "|---|---|---:|---:|---:|"]
        for name, info in data["engines"].items():
            for key, samples in info["samples"].items():
                s = summarize(samples)
                require(s == info["summary"][key], "並行更新の集計が一致しません")
                lines.append(f"| {LABELS[name]} | {key} | {s['tps']:.1f} | {s['p50_ms']:.3f} | {s['p95_ms']:.3f} |")
    else:
        lines += ["| 製品 | 条件 | 内部中央値 (ms) | 通常中央値 (ms) |", "|---|---|---:|---:|"]
        for name, info in data["engines"].items():
            for internal in (True, False):
                validate_samples(info, data["queries"], rounds, internal)
            for key in data["queries"]:
                pair = [median(info[m][key][i] for i in usable) / 1e6 for m in ("internal_ns", "samples_ns")]
                lines.append(f"| {LABELS[name]} | {key} | {pair[0]:.4f} | {pair[1]:.4f} |")
    return "\n".join(lines)


def run(base, command):
    marks = []
    tmp = Path(base + ".json.tmp")
    interactive = "workloads.writecost" in command
    with tmp.open("x") as out, subprocess.Popen(command, stdout=out, stderr=subprocess.PIPE,
            stdin=subprocess.PIPE if interactive else None, text=True) as process:
        for line in process.stderr:
            if interactive and line.startswith("lab-io "):
                from reports.container_io import sample
                print(sample(line.strip()), file=process.stdin, flush=True)
                continue
            wall, mono = time.time_ns(), time.monotonic_ns()
            match = re.fullmatch(r"iteration (-?\d+) (\d+)", line.strip())
            if match:
                marks.append([int(match[1]), wall, mono, int(match[2])])
            print(line, end="", file=sys.stderr, flush=True)
        if process.wait():
            raise SystemExit(process.returncode)
    data = json.loads(tmp.read_text())
    data["marks_ns"] = marks
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    tmp.rename(base + ".json")
    Path(base + ".md").write_text(render(data) + "\n")
    print(base + ".json", base + ".md", sep="\n")


if __name__ == "__main__":
    run(sys.argv[1], sys.argv[2:])
