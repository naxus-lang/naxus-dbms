"""Check a bounded PostgreSQL COPY subset and time the Native decode loop on macOS."""
import argparse
import csv
import itertools
import os
from pathlib import Path
import pty
import random
import re
from select import select
from shutil import copyfile
from statistics import median
import struct
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
import time

ROOT = Path(__file__).resolve().parent
LAB = ROOT.parents[2] / "benchmarks"
sys.path.insert(0, str(LAB))
from datasets.messages import body

MODES = ("numbers", "view", "owned")
HEADER = b"PGCOPY\n\xff\r\n\0" + bytes(8)
TRAILER = b"\xff\xff"
REPS = 200_000
# Independently written, including negative int4 and a zero byte in bytea.
KNOWN = bytes.fromhex("""
    50 47 43 4f 50 59 0a ff 0d 0a 00 00000000 00000000
    0003 00000004 00000007 00000004 ffffffff 00000002 00ff ffff""")
SAMPLE = [(7, -1, b"\0\xff")]


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def encode(rows, numbers=False):
    result = bytearray(HEADER)
    for key, score, payload in rows:
        result += struct.pack(">hiiii", 2 if numbers else 3, 4, key, 4, score)
        if not numbers:
            result += struct.pack(">i", len(payload)) + payload
    return bytes(result) + TRAILER


def fixtures():
    yield "empty", []
    yield "known", SAMPLE
    yield "limits", [(-2**31, 2**31-1, b""), (2**31-1, -2**31, bytes(range(256)))]
    yield "max_rows", [(i, i-91, b"") for i in range(185)]
    rng = random.Random(29)
    yield "mixed", [(i, -i, rng.randbytes(i*7)) for i in range(27)]
    yield "zero", [(i, i*5, b"") for i in range(1, 8)]
    for length in (16, 63, 64, 65, 127, 128, 129, 511, 512, 513):
        kinds = {16: ("fixed", "numbered"), 512: ("fixed", "numbered", "varied")}.get(length, ("fixed",))
        for kind in kinds:
            notes = []
            for i in range(1, 8):
                text = body(i, kind == "varied")
                if kind == "numbered":
                    text = text.replace("Report 0000000", f"Report {i:07d}", 1)
                notes.append((i, i*5, text[:length].ljust(length).encode("ascii")))
            yield f"{kind}-{length}", notes
    yield "max_body", [(1, 5, rng.randbytes(4053))]


def malformed():
    for i in range(len(KNOWN)):
        yield f"cut-{i}", KNOWN[:i]
    for i in range(19):
        yield f"header-{i}", KNOWN[:i] + bytes([KNOWN[i] ^ 1]) + KNOWN[i+1:]
    for i, value in [(19, "0002"), (21, "00000003"), (29, "ffffffff"),
                     (37, "00000003"), (37, "7fffffff"), (37, "ffffffff"),
                     (37, "80000000"), (43, "0000")]:
        raw = bytes.fromhex(value)
        yield f"field-{i}-{value}", KNOWN[:i] + raw + KNOWN[i+len(raw):]
    yield "extra", KNOWN + b"\0"
    yield "bad-second-row", KNOWN[:-2] + KNOWN[19:-1]
    yield "size-plus-one", encode([(1, 5, bytes(4054))])
    yield "rows-plus-one", encode([(i, 0, b"") for i in range(186)])


def postgres(rows, numbers):
    # No tables or writes. Ask the real server to serialize the values.
    columns = "id, score" if numbers else "id, score, body"
    if rows:
        values = ",".join(f"(({k})::int4,({s})::int4,decode('{b.hex()}','hex'))" for k, s, b in rows)
        query = f"SELECT {columns} FROM (VALUES {values}) AS v(id,score,body)"
    else:
        query = f"SELECT {columns} FROM (VALUES (0,0,''::bytea)) AS v(id,score,body) WHERE false"
    sql = f"COPY ({query}) TO STDOUT (FORMAT binary)"
    cmd = ["docker", "compose", "--env-file", "out/lab.env", "-f", "docker/compose.yaml",
           "exec", "-T", "pg", "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
           "-U", "postgres", "-d", "lab", "-c", sql]
    return sp.check_output(cmd, cwd=LAB, timeout=30)


def validate(exe, cases):
    count = 0
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        output = folder/"output.bin"
        for name, raw, projected in cases:
            (folder/"input.bin").write_bytes(raw)
            for mode in MODES:
                result = sp.run([exe, mode], cwd=folder, timeout=10, capture_output=True)
                expected = 2 if projected is None else 0
                check(result.returncode == expected and not result.stderr and not result.stdout,
                      (name, mode, result.returncode, result.stderr))
                if expected:
                    check(not output.exists(), (name, mode, "partial output"))
                else:
                    want = projected if mode == "numbers" else raw
                    check(output.read_bytes() == want, (name, mode, "wrong output"))
                    output.unlink()
                count += 1
    print(exe.parent.name, count, "checks passed", flush=True)


def measured(exe, folder, mode, expected, output):
    # A PTY keeps puts line-buffered. Exclude file I/O, encoding and startup.
    master, slave = pty.openpty()
    with os.fdopen(master, "rb", buffering=0) as stream, os.fdopen(slave, "wb") as terminal:
        def receive():
            if not select([stream], [], [], 15)[0]:
                raise TimeoutError("missing timing marker")
            return stream.readline().strip()

        with sp.Popen([exe, mode, "bench"], cwd=folder, stdout=terminal) as proc:
            try:
                check(receive() == b"begin", "bad start")
                start = time.perf_counter_ns()
                result = receive()
                elapsed = time.perf_counter_ns() - start
                check(int(result) == expected * REPS, (mode, result))
                check(proc.wait(timeout=10) == 0 and not select([stream], [], [], 0)[0], mode)
            finally:
                if proc.poll() is None:
                    proc.kill()
    check(output.read_bytes() == (folder/(mode + ".expected")).read_bytes(), mode)
    output.unlink()
    return elapsed


def bench(exe, inputs):
    samples = []
    memory = []
    orders = list(itertools.permutations(MODES))
    for name, rows in inputs.items():
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            output = folder/"output.bin"
            raw = encode(rows)
            (folder/"input.bin").write_bytes(raw)
            for mode in MODES:
                (folder/(mode + ".expected")).write_bytes(encode(rows, mode == "numbers"))
            expected = sum(key + 3*score for key, score, _ in rows)
            payload = sum(len(b) for _, _, b in rows)
            for run in range(-2, 12):
                for mode in orders[run % len(orders)]:
                    ns = measured(exe, folder, mode, expected, output)
                    if run >= 0:
                        copied = payload if mode == "owned" else 0
                        samples.append((name, mode, run, len(rows), len(raw), payload,
                                        len(raw) - payload + copied, copied, REPS, ns, ns/REPS))
            for order in (orders[0], orders[3], orders[4]):
                for mode in order:
                    proc = sp.run(["/usr/bin/time", "-l", exe, mode, "bench"], cwd=folder,
                                  capture_output=True, text=True, check=True, timeout=15)
                    check(proc.stdout.splitlines() == ["begin", str(expected*REPS)], "RSS checksum")
                    check(output.read_bytes() == (folder/(mode + ".expected")).read_bytes(), mode)
                    output.unlink()
                    rss = int(re.search(r"(\d+)\s+maximum resident set size", proc.stderr)[1])
                    memory.append((name, mode, rss))
        print(name, *(f"{mode} {median(r[-1] for r in samples if r[:2] == (name, mode)):.2f} ns"
                      for mode in MODES), flush=True)
    for filename, header, records in [
        ("samples.csv", "case mode round rows input_bytes body_bytes logical_read_bytes copied_body_bytes reps elapsed_ns ns_per_batch", samples),
        ("rss.csv", "case mode peak_rss_bytes", memory),
    ]:
        with (ROOT/"out"/filename).open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(header.split())
            writer.writerows(records)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("sdk", type=Path)
    parser.add_argument("--postgres", action="store_true", help="also compare with the running lab server")
    parser.add_argument("--bench", action="store_true")
    args = parser.parse_args()
    cli = args.sdk.resolve()/"bin/naxus"
    check(encode(SAMPLE) == KNOWN, "invalid reference")
    inputs = dict(fixtures())
    cases = []
    for name, rows in inputs.items():
        raw, projected = encode(rows), encode(rows, True)
        if args.postgres:
            raw, projected = postgres(rows, False), postgres(rows, True)
            check((raw, projected) == (encode(rows), encode(rows, True)), (name, "PostgreSQL mismatch"))
        cases.append((name, raw, projected))
    print("valid", len(cases), "postgres", args.postgres, flush=True)
    cases.extend((name, data, None) for name, data in malformed())
    sp.run([cli, "check"], check=True, cwd=ROOT)
    for profile in ("debug", "release"):
        sp.run([cli, "build"] + (["--release"] if profile == "release" else []), check=True, cwd=ROOT)
        exe = ROOT/"out"/profile/"decode-probe"
        validate(exe, cases)
    if args.bench:
        trials = [(k, v) for k, v in inputs.items() if "-" in k or k in ("zero", "max_body")]
        label = str(time.time_ns())
        for attempt in (1, 2):
            if attempt == 2:
                random.Random(29).shuffle(trials)
            bench(exe, dict(trials))
            for file in ("samples", "rss"):
                copyfile(ROOT/"out"/f"{file}.csv", ROOT/"out"/f"{file}-{label}-{attempt}.csv")
            print(label, attempt, flush=True)


if __name__ == "__main__":
    main()
