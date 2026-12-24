"""M29.1.4. Compare Native operations with an ordered dict and optionally real PostgreSQL."""
import argparse
from collections import Counter
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from check import (ROOT, PAIR, KNOWN, EMPTY, CREATE, EXPORT, malformed, pack, psql,
                   require, to_pg, total)
from check_files import (STORE, build, contents, error, inputs, run, sizes, snapshot,
                         test_sdk)

# Handwritten answer for the update from (01 -> 00 ff, 02 -> empty).
UPDATED = bytes.fromhex("""
    5047434f50590aff0d0a00 00000000 00000000
    0002 00000001 01 00000001 fe
    0002 00000001 03 00000000
    ffff""")
EXAMPLE = [("get", b"\2"), ("get", b"\3"), ("replace", b"\1", b"\xfe"),
           ("delete", b"\2"), ("add", b"\3", b"")]


def step(state, operation):
    """Apply to a copy and check the complete serialized size, independently of Native spans."""
    op, key, *args = operation
    if op == "get":
        return state, state.get(key, "missing")
    if op == "add" and key in state:
        return state, "exists"
    if op != "add" and key not in state:
        return state, "missing"
    new = state.copy()
    if op == "delete":
        del new[key]
    else:
        new[key] = args[0]
    if len(new) > 256 or len(pack(new.items())) > 1048576:
        return state, "limit"
    return new, op


def reply(result):
    if isinstance(result, bytes):
        lines = ["found", str(len(result)), *map(str, result)]
        return ("\n".join(lines)+"\n").encode()
    return (result+"\n").encode()


def sequences():
    yield "example", PAIR, EXAMPLE
    yield "empty", PAIR, [("delete", b"\1"), ("delete", b"\2"), ("get", b"\1"),
                          ("delete", b"\2"), ("replace", b"\2", b"x")]
    yield "order", PAIR, [
        ("add", b"\1", b"wrong"), ("get", b"\1"), ("replace", b"\1", b""),
        ("get", b"\1"), ("add", b"\0", b"\0\xff"), ("delete", b"\2"),
        ("add", b"\2", b"new"), ("get", b"\2"), ("replace", b"\0", b"\0"),
        ("delete", b"\0"), ("get", b"\0"), ("delete", b"\0")]
    # Shared prefixes, embedded zeros, byte 255, max-length keys and empty values.
    keys = [b"\0", b"\0\0", b"\xff", b"\xff\0", b"a"*255, b"a"*255+b"\0",
            b"a"*255+b"\xff", *[bytes([i]) for i in range(1, 10)]]
    for seed in range(29140, 29146):
        rng = Random(seed)
        start = [(k, rng.randbytes(i)) for i, k in enumerate(rng.sample(keys, 6))]
        ops = []
        for _ in range(64):
            op = rng.choice(["get", "add", "replace", "delete"])
            key = rng.choice(keys)
            if op in ("add", "replace"):
                ops.append((op, key, rng.randbytes(rng.choice([0, 1, 2, 31, 256]))))
            else:
                ops.append((op, key))
        yield str(seed), start, ops


def arguments(d, operations):
    names = {}
    result = []
    for op, *fields in operations:
        args = [op]
        for b in fields:
            if b not in names:
                names[b] = f"arg{len(names)}"
                (d/names[b]).write_bytes(b)
            args.append(names[b])
        result.append(args)
    return result


def verify(exe, wire, rows, probes=()):
    # A new reader has no access to previous files or operation arguments.
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d/STORE).write_bytes(wire)
        run(exe, d, ["load", STORE, "fields"], stdout=sizes(rows))
        require((d/"fields").read_bytes() == contents(rows), "reopened contents")
        expected = dict(rows)
        for i, key in enumerate(probes):
            (d/"probe").write_bytes(key)
            out = f"found{i}"
            if key in expected:
                run(exe, d, ["get", STORE, "probe", out])
                require((d/out).read_bytes() == expected[key], ("get", i))
            else:
                run(exe, d, ["get", STORE, "probe", out], 4)
                require(not (d/out).exists(), ("resurrected key", i))
        require((d/STORE).read_bytes() == wire, "reader changed the file")


def prefixes(exe, label, start, operations, counts, postgres=False):
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        run(exe, d, ["save", "A", *inputs(d, start)])
        old = (d/"A").read_bytes()
        require(old == pack(start), (label, "initial"))
        if label == "example":
            require(old == KNOWN, "fixed A")
        args, expected = [], b""
        state = dict(start)
        for i, (operation, paths) in enumerate(zip(operations, arguments(d, operations)), 1):
            state, result = step(state, operation)
            counts["found" if isinstance(result, bytes) else result] += 1
            expected += reply(result)
            args.extend(paths)
            # Replay every prefix in one process so even transient mistakes
            # later hidden by another update are visible in the snapshot.
            name = f"step{i}"
            run(exe, d, ["edit", "A", name, *args], stdout=expected)
            wire = (d/name).read_bytes()
            require(wire == pack(state.items()), (label, i, operation[0], "snapshot"))
            require((d/"A").read_bytes() == old, (label, i, "original changed"))
            verify(exe, wire, list(state.items()))
        if label == "example":
            require(wire == UPDATED, "fixed B")
        if label == "empty":
            require(wire == EMPTY, "expected a zero-row COPY frame")
        probes = sorted({k for k, v in start} | {op[1] for op in operations})
        verify(exe, wire, list(state.items()), probes)
        verify(exe, old, start, probes)
        if postgres:
            require(to_pg(wire) == wire, (label, "import Native snapshot"))


def chain(exe):
    # Restore each new file as the only source of the next edit.
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        run(exe, d, ["save", "step0", *inputs(d, PAIR)])
        history = [PAIR]
        state = dict(PAIR)
        ops = EXAMPLE + [("delete", b"\1"), ("delete", b"\3"), ("get", b"\2"),
                         ("add", b"\2", b"new"), ("delete", b"\2"), ("get", b"\2")]
        for i, (op, args) in enumerate(zip(ops, arguments(d, ops))):
            state, result = step(state, op)
            run(exe, d, ["edit", f"step{i}", f"step{i+1}", *args], stdout=reply(result))
            history.append(list(state.items()))
        for i, rows in enumerate(history):
            wire = (d/f"step{i}").read_bytes()
            require(wire == pack(rows), ("history", i))
            verify(exe, wire, rows, [b"\1", b"\2", b"\3"])
        print("restart chain snapshots", len(history), "OK")


def limits():
    full = total(1048576)
    key, value = full[-1]
    yield "size", full, [
        ("replace", key, value+b"!"), ("add", b"x", b""),
        ("replace", key, value[:-11]), ("add", b"x", b""),
        ("replace", b"x", b"1"), ("delete", b"x"), ("replace", key, value)]
    rows = [(i.to_bytes(2, "big"), b"") for i in range(256)]
    yield "count", rows, [
        ("add", b"x", b"more"), ("add", rows[0][0], b"same"),
        ("replace", rows[-1][0], b"changed"), ("delete", rows[128][0]),
        ("add", b"x", b"new"), ("get", rows[128][0]), ("get", b"x")]
    yield "fields", [], [
        ("add", b"\0"*256, bytes(range(256))*256), ("get", b"\0"*256),
        ("replace", b"\0"*256, b""), ("get", b"\0"*256),
        ("replace", b"\0"*256, b"\xff"*65536), ("delete", b"\0"*256)]


def reject(exe):
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        for name, value in {"A": KNOWN, "old": b"untouched", "k": b"\1", "v": b"x",
                            "empty": b"", "long": bytes(257), "big": bytes(65537)}.items():
            (d/name).write_bytes(value)
        (d/"alias").symlink_to("A")
        before = snapshot(d)
        run(exe, d, ["edit", "A", "B"], 1)
        cases = [
            (["bad", "k"], 1), (["replace", "k"], 1), (["delete"], 1),
            (["get", "empty"], 2), (["delete", "long"], 2),
            (["add", "long", "v"], 2), (["replace", "k", "big"], 2),
            (["add", "k", "big"], 2)]
        for tail, status in cases:
            run(exe, d, ["edit", "A", "B", "delete", "k", *tail], status, b"delete\n")
            require(snapshot(d) == before, ("invalid operation", tail))
        for dest in ("A", "old", "alias"):
            run(exe, d, ["edit", "A", dest, "delete", "k"], 7, b"delete\n"+error("openWrite", dest))
        run(exe, d, ["edit", "A", "B", "delete", "k", "add", "k", "absent"],
            7, b"delete\n"+error("openRead", "absent"))
        require(snapshot(d) == before and (d/"alias").is_symlink(), "existing destination or input")
        bad = 0
        for label, wire in malformed():
            (d/"invalid").write_bytes(wire)
            run(exe, d, ["edit", "invalid", "B", "delete", "k"], 2)
            require(snapshot(d) == {**before, "invalid": wire}, label)
            bad += 1
        print("invalid sources", bad, "arguments/paths", len(cases)+5, "OK")


def faults(exe):
    for kind in ("read-error", "write-error", "close-error"):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            (d/"A").write_bytes(KNOWN)
            (d/"k").write_bytes(b"\1")
            (d/"v").write_bytes(b"\xfe")
            final = pack([(b"\1", b"\xfe"), (b"\2", b"")])
            if kind == "read-error":
                (d/STORE).write_bytes(b"x")
                before = snapshot(d)
                run(exe, d, ["edit", "A", "B", "delete", "k", "add", "k", STORE],
                    7, b"delete\n"+error("read", STORE), kind, 1, b"read-error 1\nclosed 1\n")
                require(snapshot(d) == before, "failed operand read")
            else:
                before = snapshot(d)
                op, length, trace = ("write", 17, b"write-error 17\nclosed 17\n") if kind == "write-error" else (
                    "close", 44, b"close-error 44\n")
                run(exe, d, ["edit", "A", STORE, "replace", "k", "v"],
                    7, b"replace\n"+error(op, STORE), kind, length, trace)
                require(snapshot(d) == {**before, STORE: final[:length]}, kind)
            run(exe, d, ["edit", "A", "retry", "replace", "k", "v"], stdout=b"replace\n")
            require((d/"A").read_bytes() == KNOWN and (d/"retry").read_bytes() == final, kind)
    print("operand read, partial write, late close and retries OK")


def regular(exe, postgres):
    common, bounds = Counter(), Counter()
    for label, start, ops in sequences():
        prefixes(exe, label, start, ops, common, postgres)
    print("common steps", sum(common.values()), dict(common))
    for label, start, ops in limits():
        prefixes(exe, label, start, ops, bounds, postgres)
    print("boundary steps", sum(bounds.values()), dict(bounds))
    chain(exe)
    reject(exe)


def literal(b):
    return f"decode('{b.hex()}','hex')"


def compare_pg():
    print("PostgreSQL", psql(["-At", "-c", "SHOW server_version"], b"").decode().strip())
    steps = 0
    for label, start, operations in sequences():
        statements = [CREATE]
        state = dict(start)
        for k, v in start:
            statements.append(f"INSERT INTO pg_temp.kv(k,v) VALUES({literal(k)},{literal(v)})")
        expected = []
        for operation in operations:
            op, key, *fields = operation
            k = literal(key)
            if op == "get":
                statements.append(f"SELECT coalesce((SELECT 'found:'||encode(v,'hex') "
                                  f"FROM pg_temp.kv WHERE k={k}), 'missing')")
            else:
                if op == "add":
                    sql = (f"INSERT INTO pg_temp.kv(k,v) VALUES({k},{literal(fields[0])}) "
                           "ON CONFLICT(k) DO NOTHING")
                elif op == "delete":
                    sql = f"DELETE FROM pg_temp.kv WHERE k={k}"
                else:
                    sql = f"UPDATE pg_temp.kv SET v={literal(fields[0])} WHERE k={k}"
                refused = "exists" if op == "add" else "missing"
                statements.append(f"WITH changed AS ({sql} RETURNING 1) "
                                  f"SELECT CASE WHEN EXISTS (SELECT FROM changed) "
                                  f"THEN '{op}' ELSE '{refused}' END")
            statements.append("SELECT coalesce(string_agg(encode(k,'hex')||'='||encode(v,'hex'),"
                              "',' ORDER BY seq),'empty') FROM pg_temp.kv")
            state, result = step(state, operation)
            expected.append("found:"+result.hex() if isinstance(result, bytes) else result)
            expected.append(",".join(k.hex()+"="+v.hex() for k, v in state.items()) or "empty")
            steps += 1
        output = psql(["-At"], (";\n".join(statements)+";\n").encode()).decode().splitlines()
        require(len(output) == len(expected), (label, len(output), len(expected)))
        for i, (actual, want) in enumerate(zip(output, expected)):
            require(actual == want, (label, "PostgreSQL", i//2+1, i%2, actual[:80], want[:80]))
    print("PostgreSQL operations and complete ordered states", steps, "OK")
    # The temporary table does not enforce the application's size and row caps.
    for label, rows, ops in limits():
        if label == "fields":
            continue
        op, key, value = ops[0]
        expected = dict(rows)
        expected[key] = value
        if op == "add":
            sql = f"INSERT INTO pg_temp.kv(k,v) VALUES({literal(key)},{literal(value)})"
        else:
            sql = f"UPDATE pg_temp.kv SET v=v||decode('21','hex') WHERE k={literal(key)}"
        wire = psql(["-c", CREATE, "-c", "COPY pg_temp.kv(k,v) FROM STDIN (FORMAT binary)",
                     "-c", sql, "-c", EXPORT], pack(rows))
        require(wire == pack(expected.items()), (label, "PostgreSQL boundary"))
        print("PostgreSQL accepted", len(expected), "rows", len(wire), "bytes")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("sdk", type=Path)
    parser.add_argument("--postgres", action="store_true", help="run the PostgreSQL temporary-table checks")
    args = parser.parse_args()
    sdk = args.sdk.resolve()
    if args.postgres:
        compare_pg()
    with TemporaryDirectory() as tmp:
        local, project = test_sdk(sdk, Path(tmp))
        for profile in ("debug", "release"):
            print(profile)
            regular(build(sdk, ROOT, profile), args.postgres)
            if args.postgres:
                print("PostgreSQL imported 12 final snapshots OK")
            faults(build(local, project, profile))


if __name__ == "__main__":
    main()
