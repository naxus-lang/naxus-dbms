"""M29.2. Inspect every reference and compare scans and point reads to a sorted dict."""
import argparse
from bisect import bisect_left
from collections import Counter
from pathlib import Path
from random import Random
from struct import pack as binary, unpack_from
from tempfile import TemporaryDirectory

from check import ROOT, PAIR, EMPTY, KNOWN, pack, require, to_pg
from check_files import build, error, run, test_sdk

BUDGETS = (4096, 8192, 16384)


def checksum(blob):
    s = 1
    for b in blob:
        s = (s*257+b) % 2**31
    return s


def directory(d, generation):
    root = (d/f"g{generation}/root").read_bytes()
    version, owner, budget, count = unpack_from(">IIII", root)
    require((version, owner) == (1, generation) and budget in BUDGETS and count <= 1024, "header")
    pos, refs = 16, []
    for _ in range(count):
        length, = unpack_from(">H", root, pos)
        key = root[pos+2:pos+2+length]
        pos += 2+length
        g, slot, size, tag = unpack_from(">IHII", root, pos)
        pos += 14
        require(0 < g <= generation and slot < 1024 and 1 <= len(key) <= 256, "descriptor")
        refs.append((key, f"g{g}/p{slot}", size, tag))
    require(root[pos:] == binary(">I", checksum(root[:pos])), "root check")
    require(len({r[1] for r in refs}) == count, "aliased leaves")
    return refs


def audit(d, generation, state, budget):
    refs = directory(d, generation)
    rows = sorted(state.items())
    keys = [k for k, v in rows]
    require(bool(refs) == bool(rows), "empty root")
    if refs:
        require(refs[0][0] == keys[0], "initial separator")
    created = {f"g{generation}/root"}
    for i, (key, name, size, tag) in enumerate(refs):
        begin = bisect_left(keys, key)
        end = bisect_left(keys, refs[i+1][0]) if i+1 < len(refs) else len(keys)
        require(1 <= end-begin <= 128 and keys[begin] == key, ("range", i))
        blob = (d/name).read_bytes()
        require(blob == pack(rows[begin:end]), ("leaf contents", generation, name))
        require(len(blob) == size and checksum(blob) == tag, ("leaf check", name))
        require(size <= budget or end-begin == 1, ("oversize", name))
        if name.startswith(f"g{generation}/"):
            created.add(name)
    paths = {str(p.relative_to(d)) for p in (d/f"g{generation}").iterdir()}
    require(paths == created, ("unreferenced writes", paths-created))
    return refs


def point(exe, d, generation, state, key):
    (d/"key").write_bytes(key)
    args = ["page-get", str(generation), "key", "value"]
    run(exe, d, args, 0 if key in state else 4)
    path = d/"value"
    if key in state:
        require(path.read_bytes() == state[key], ("wrong value", generation, key[:12]))
        path.unlink()
    else:
        require(not path.exists(), ("unexpected key", key[:12]))


def scan(exe, d, generation, state):
    run(exe, d, ["page-scan", str(generation), "scan"])
    wire = (d/"scan").read_bytes()
    require(wire == pack(sorted(state.items())), ("scan", generation))
    (d/"scan").unlink()
    return wire


def init(exe, d, state, budget):
    # Reverse input order on purpose. The public scan order is unsigned key order.
    (d/"initial").write_bytes(pack(sorted(state.items(), reverse=True)))
    run(exe, d, ["page-init", "1", str(budget), "initial"])
    return audit(d, 1, state, budget)


def change(exe, d, gen, state, op, k, value):
    (d/"key").write_bytes(k)
    args = ["page-"+op, str(gen), str(gen+1), "key"]
    if op != "delete":
        (d/"new").write_bytes(value)
        args.append("new")
    code = 0
    if op == "add" and k in state:
        code = 5
    if op != "add" and k not in state:
        code = 4
    run(exe, d, args, code)
    if code:
        require(not (d/f"g{gen+1}").exists(), "published a refusal")
    elif op == "delete":
        del state[k]
    else:
        state[k] = value
    return code


def mixed(exe, budget, postgres):
    rng = Random(2920)
    keys = [i.to_bytes(2, "big") for i in range(0, 192, 2)]
    state = {k: rng.randbytes(320+i % 7*53) for i, k in enumerate(keys)}
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        refs = init(exe, d, state, budget)
        gen = 1
        initial = state.copy()
        original = {p.name: p.read_bytes() for p in (d/"g1").iterdir()}
        scan(exe, d, gen, state)
        for k in state:
            point(exe, d, gen, state, k)
        # Change three distinct leaf minima, insert before the first and after
        # the last key, split around a very large value, delete and reinsert.
        first, middle, last = (refs[i][0] for i in (0, len(refs)//2, -1))
        ops = [("delete", first, b""), ("replace", middle, bytes(65536)),
               ("delete", last, b""), ("add", b"\0", b""), ("add", b"\xff"*256, b"x"),
               ("delete", middle, b""), ("add", middle, b"\0\xff"),
               ("add", middle, b"never"), ("replace", first, b"missing"),
               ("delete", first, b""), ("add", first, b"back"), ("add", last, b"")]
        # Same operations across page sizes after the fixed boundary probes.
        for i in range(24):
            key = keys[rng.randrange(len(keys))]
            ops.append(("replace", key, rng.randbytes([0, 1, 510, 5090, 17000, 200][i % 6])))
            ops.append(("delete", key, b""))
            ops.append(("add", key, rng.randbytes(64+i)))
        counts = Counter()
        unchanged, removed, splits = 0, 0, 0
        for op, k, v in ops:
            previous = refs
            code = change(exe, d, gen, state, op, k, v)
            counts[op if not code else "refused"] += 1
            if not code:
                gen += 1
            refs = audit(d, gen, state, budget)
            old = {r[1] for r in previous}
            new = {r[1] for r in refs}
            require(len(old-new) == (0 if code else 1), (op, gen, "unaffected leaf rewritten"))
            if not code:
                unchanged += len(old & new)
                splits += int(len(new) > len(old))
                removed += int(len(new) < len(old))
            wire = scan(exe, d, gen, state)
            point(exe, d, gen, state, k)
        for k in sorted(initial.keys() | state.keys() | {b"absent"}):
            point(exe, d, gen, state, k)
        require(original == {p.name: p.read_bytes() for p in (d/"g1").iterdir()}, "initial files changed")
        scan(exe, d, 1, initial)
        if postgres:
            require(to_pg(wire) == wire, "PostgreSQL mixed")
        require(splits and removed and unchanged, "no split or reuse")
        print("mixed", budget, dict(counts), "generations", gen, "split/removed/shared", splits, removed, unchanged)


def extremes(exe, postgres):
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        state = {}
        init(exe, d, state, 8192)
        require(scan(exe, d, 1, state) == EMPTY, "empty")
        point(exe, d, 1, state, b"a")
        for gen, op in enumerate(("add", "delete", "add", "delete"), 1):
            require(change(exe, d, gen, state, op, b"\xff", b"") == 0, op)
            audit(d, gen+1, state, 8192)
            scan(exe, d, gen+1, state)
            point(exe, d, gen+1, state, b"\xff")
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        state = {i.to_bytes(2, "big"): b"" for i in range(256)}
        require(len(init(exe, d, state, 8192)) == 2, "128 rows per leaf")
        for i in range(17):
            k = b"\x80"+bytes([i])
            require(change(exe, d, i+1, state, "add", k, bytes([i])*65536) == 0, "growth")
        refs = audit(d, 18, state, 8192)
        wire = scan(exe, d, 18, state)
        require(len(state) == 273 and len(wire) > 1048576, "multiple frames")
        for k in state:
            point(exe, d, 18, state, k)
        if postgres:
            require(to_pg(wire) == wire, "PostgreSQL growth")
        print("empty/reinsert OK, growth", len(state), len(wire), "bytes", len(refs), "leaves")

def capacity(exe):
    # Construct the largest directory independently, with one row per leaf.
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d/"g1").mkdir()
        root = bytearray(binary(">IIII", 1, 1, 4096, 1024))
        state = {}
        for i in range(1024):
            key = i.to_bytes(2, "big")
            state[key] = b"x"
            leaf = pack([(key, b"x")])
            (d/f"g1/p{i}").write_bytes(leaf)
            root.extend(binary(">H2sIHII", 2, key, 1, i, len(leaf), checksum(leaf)))
        root.extend(binary(">I", checksum(root)))
        (d/"g1/root").write_bytes(root)
        scan(exe, d, 1, state)
        (d/"key").write_bytes(b"z")
        (d/"new").write_bytes(bytes(4096))
        run(exe, d, ["page-add", "1", "2", "key", "new"], 6)
        require(not (d/"g2").exists(), "published too many leaves")
        scan(exe, d, 1, state)
        require(change(exe, d, 1, state, "delete", b"\0\0", b"") == 0, "free a slot")
        require(change(exe, d, 2, state, "add", b"z", bytes(4096)) == 0, "reuse capacity")
        require(len(audit(d, 3, state, 4096)) == 1024, "restored capacity")
        scan(exe, d, 3, state)
        point(exe, d, 3, state, b"z")
        print("1024 leaves, 1025 refused, delete and add OK")


def integrity(exe):
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        rows = {bytes([i]): bytes([i])*1800 for i in range(6)}
        refs = init(exe, d, rows, 4096)
        require(len(refs) == 3, "expected three leaves")
        path = d/"g1/root"
        root = path.read_bytes()
        (d/"key").write_bytes(b"\0")
        (d/"new").write_bytes(b"x")
        for args in [["page-init", "1", "4096", "initial"], ["page-add", "1", "2", "key", "new"]]:
            if args[0] == "page-init":
                run(exe, d, args, 7, error("createDirectory", "g1"))
            else:
                run(exe, d, args, 5)
        for name in ("0", "01", "../1", "1000000000"):
            run(exe, d, ["page-scan", name, "bad"], 1)
        run(exe, d, ["page-init", "2", "8000", "initial"], 1)
        run(exe, d, ["page-delete", "1", "1", "key"], 1)
        (d/"oversize").write_bytes(bytes(65537))
        run(exe, d, ["page-replace", "1", "2", "key", "oversize"], 2)
        require(path.read_bytes() == root and not (d/"g2").exists(), "published invalid operation")

        def retag(buf):
            return buf[:-4]+binary(">I", checksum(buf[:-4]))

        def invalid():
            run(exe, d, ["page-scan", "1", "bad"], 2)
            require(not (d/"bad").exists(), "published invalid scan")

        for cut in range(len(root)):
            path.write_bytes(root[:cut])
            invalid()
        path.write_bytes(root[:-1]+bytes([root[-1] ^ 1]))
        invalid()
        # Recompute the check so structural validation is exercised independently.
        edits = [(0, ">I", 2), (4, ">I", 2), (8, ">I", 0), (12, ">I", 1025),
                 (12, ">I", 2), (16, ">H", 257), (19, ">I", 2), (23, ">H", 1024),
                 (25, ">I", 65824), (35, ">B", 0), (35, ">B", 3)]
        for offset, fmt, value in edits:
            buf = bytearray(root)
            replacement = binary(fmt, value)
            buf[offset:offset+len(replacement)] = replacement
            path.write_bytes(retag(buf))
            invalid()
        path.write_bytes(root)
        leaf = d/refs[0][1]
        good = leaf.read_bytes()
        for blob in (good[:-1], good+b"!", good[:50]+b"!"+good[51:]):
            leaf.write_bytes(blob)
            invalid()
            run(exe, d, ["page-replace", "1", "2", "key", "new"], 2)
            require(not (d/"g2").exists(), "changed a corrupt leaf")
        for keys in ((0, 0), (1, 0), (0, 2)):
            forged = pack([(bytes([k]), rows[bytes([k])]) for k in keys])
            leaf.write_bytes(forged)
            path.write_bytes(retag(root[:29]+binary(">I", checksum(forged))+root[33:]))
            invalid()
        path.write_bytes(root)
        leaf.write_bytes(good)
        # A point read of the first leaf must not silently scan the others.
        other = d/refs[-1][1]
        other.rename(d/"withheld")
        point(exe, d, 1, rows, b"\0")
        run(exe, d, ["page-scan", "1", "bad"], 7, error("openRead", refs[-1][1]))
        require(not (d/"bad").exists(), "missing leaf")
        (d/"withheld").rename(other)
        scan(exe, d, 1, rows)
        print("invalid root cuts", len(root), "other root", len(edits)+1, "leaf 6, withheld leaf OK")


def fault_sdk(sdk, tmp):
    local, project = test_sdk(sdk, tmp)
    path = local/"runtime/io_test.h"
    source = path.read_text()
    match = 'return path->len == 9 && !memcmp(path->data, "store.bin", 9);'
    require(source.count(match) == 1, "test hook changed")
    path.write_text(source.replace(match, """
    const char *mode = getenv("KV_TEST_IO");
    const char *name = mode && !strcmp(mode, "close-error") ? "g2/root" : "g2/p0";
    return path->len == strlen(name) && !memcmp(path->data, name, path->len);"""))
    return local, project


def faults(exe):
    for mode in ("write-error", "close-error"):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            state = dict(PAIR)
            init(exe, d, state, 8192)
            (d/"key").write_bytes(b"\1")
            (d/"new").write_bytes(b"x")
            args = ["page-replace", "1", "2", "key", "new"]
            if mode == "write-error":
                run(exe, d, args, 7, error("write", "g2/p0"), mode, 17, b"write-error 17\nclosed 17\n")
                require((d/"g2/p0").stat().st_size == 17 and not (d/"g2/root").exists(), "partial leaf")
            else:
                run(exe, d, args, 7, error("close", "g2/root"), mode, 0, b"close-error 37\n")
                require((d/"g2/root").stat().st_size == 37, "late root close")
            require(scan(exe, d, 1, state) == KNOWN, "old generation")
            args[2] = "3"
            run(exe, d, args)
            state[b"\1"] = b"x"
            scan(exe, d, 3, state)
    print("partial leaf write, late root close, old generation and retries OK")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("sdk", type=Path)
    parser.add_argument("--postgres", action="store_true")
    args = parser.parse_args()
    sdk = args.sdk.resolve()
    with TemporaryDirectory() as tmp:
        local, project = fault_sdk(sdk, Path(tmp))
        for profile in ("debug", "release"):
            print(profile)
            exe = build(sdk, ROOT, profile)
            for budget in BUDGETS:
                mixed(exe, budget, args.postgres)
            extremes(exe, args.postgres)
            capacity(exe)
            integrity(exe)
            if args.postgres:
                print("PostgreSQL imports 4 OK")
            faults(build(local, project, profile))


if __name__ == "__main__":
    main()
