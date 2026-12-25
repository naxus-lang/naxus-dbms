"""Check the Native KV codec against independent bytes and a real PostgreSQL server."""
import argparse
from pathlib import Path
import re
from random import Random
import struct
import subprocess as sp
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
LAB = ROOT.parents[1] / "benchmarks"
HEADER = b"PGCOPY\n\xff\r\n\0" + bytes(8)
TRAILER = b"\xff\xff"
# Handwritten known answers for zero rows and two (bytea, bytea) rows.
EMPTY = bytes.fromhex("5047434f50590aff0d0a00 00000000 00000000 ffff")
KNOWN = bytes.fromhex("""
    5047434f50590aff0d0a00 00000000 00000000
    0002 00000001 01 00000002 00ff
    0002 00000001 02 00000000
    ffff""")
PAIR = [(b"\1", b"\0\xff"), (b"\2", b"")]


def require(ok, context):
    if not ok:
        raise ValueError(context)


def pack(rows):
    result = bytearray(HEADER)
    for key, value in rows:
        result += struct.pack(">hi", 2, len(key)) + key
        result += struct.pack(">i", len(value)) + value
    return bytes(result) + TRAILER


def total(size):
    # Fit a single frame exactly, with distinct one-byte keys.
    count = (size - 21 + 65546) // 65547
    left = size - 21 - count * 11
    rows = []
    for i in range(count):
        n = min(left, 65536)
        rows.append((bytes([i]), Random(2900+i).randbytes(n)))
        left -= n
    require(left == 0 and len(pack(rows)) == size, size)
    return rows


def fixtures():
    yield "empty", []
    yield "known", PAIR
    yield "binary", [(b"\0", b""), (b"\0\0", bytes(range(256))),
                     (b"\xff", b"\0"), (b"\xff\0", b"\xff\0\n\r")]
    yield "keys", [(b"a"*255 + suffix, b"\0\xff") for suffix in (b"\x02", b"\x01")]
    yield "values", [(b"\xff", bytes(range(256))*256)]
    yield "rows", [(i.to_bytes(2, "big"), b"") for i in range(256)]
    for size in (4095, 4096, 4097, 4102, 1048575, 1048576):
        yield str(size), total(size)
    rng = Random(2912)
    for i in range(6):
        yield f"random-{i}", [(bytes([k])+rng.randbytes(rng.randrange(256)), rng.randbytes(rng.randrange(4097)))
                             for k in rng.sample(range(256), i*5+1)]


def invalid_rows():
    yield "empty-key", [(b"", b"")]
    yield "duplicate", PAIR + [(b"\1", b"x")]
    yield "duplicate-long", [(b"a"*256, b"12"), (b"a"*256, b"")]
    yield "key-limit", [(bytes(257), b"")]
    yield "value-limit", [(b"x", bytes(65537))]
    yield "count-limit", [(i.to_bytes(2, "big"), b"") for i in range(257)]
    yield "size-limit", total(1048577)


def null_fields():
    yield "null-key", HEADER + struct.pack(">hii", 2, -1, 0) + TRAILER
    yield "null-value", HEADER + struct.pack(">hibi", 2, 1, 1, -1) + TRAILER


def malformed():
    for label, raw in [("empty", EMPTY), ("known", KNOWN)]:
        for p in range(len(raw)):
            yield f"{label}-cut-{p}", raw[:p]
    for p in range(19):
        yield f"header-{p}", KNOWN[:p]+bytes([KNOWN[p] ^ 1])+KNOWN[p+1:]
    for offset in (21, 26, 34, 39):
        for n in (0x7fffffff, 0x80000000, 0xffffffff):
            yield f"length-{offset}-{n}", KNOWN[:offset]+struct.pack(">I", n)+KNOWN[offset+4:]
    for offset, n in [(19, 0), (19, 1), (19, 3), (32, 0xffff), (43, 2)]:
        yield f"fields-{offset}-{n}", KNOWN[:offset]+struct.pack(">H", n)+KNOWN[offset+2:]
    yield "suffix", KNOWN+b"\0"
    yield "second-stream", KNOWN+EMPTY
    yield "truncated-large", pack(total(1048576))[:-3]
    yield from null_fields()
    for label, rows in invalid_rows():
        yield label, pack(rows)


def native(exe, label, rows=None, wire=None, reject=False):
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        cmd = [exe]
        if wire is None:
            cmd.append("encode")
            for i, pair in enumerate(rows):
                for prefix, field in zip(("k", "v"), pair):
                    path = d / f"{prefix}{i}"
                    path.write_bytes(field)
                    cmd.append(path.name)
        else:
            cmd.append("decode")
            (d/"input.bin").write_bytes(wire)
        p = sp.run(cmd, cwd=d, timeout=30, capture_output=True)
        out, fields = d/"output.bin", d/"fields.bin"
        require(p.returncode == (2 if reject else 0) and not p.stderr, (label, cmd[1], p.returncode, p.stderr[:200]))
        if reject:
            require(not p.stdout and not out.exists() and not fields.exists(), (label, "partial output"))
            return
        if wire is not None:
            sizes = [len(b) for pair in rows for b in pair]
            require(list(map(int, p.stdout.splitlines())) == sizes, (label, "field boundaries"))
            require(fields.read_bytes() == b"".join(b for pair in rows for b in pair), (label, "field bytes"))
        result = out.read_bytes()
        require(result == pack(rows), (label, cmd[1], "wire"))
        return result


def psql(args, data, sqlstate=None):
    base = ["docker", "compose", "--env-file", "out/lab.env", "-f", "docker/compose.yaml",
            "exec", "-T", "pg", "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose",
            "-U", "postgres", "-d", "lab"]
    p = sp.run(base+args, cwd=LAB, input=data, capture_output=True, timeout=60)
    if sqlstate is None:
        require(p.returncode == 0, p.stderr[:500])
    else:
        match = re.search(rb"ERROR:\s+([0-9A-Z]{5}):", p.stderr)
        require(p.returncode != 0 and not p.stdout and match and match[1].decode() == sqlstate,
                (sqlstate, p.returncode, p.stderr[:500]))
    return p.stdout


CREATE = ("CREATE TEMP TABLE kv(seq bigint GENERATED ALWAYS AS IDENTITY, "
          "k bytea PRIMARY KEY, v bytea NOT NULL)")
EXPORT = "COPY (SELECT k,v FROM pg_temp.kv ORDER BY seq) TO STDOUT (FORMAT binary)"


def from_pg(rows):
    # PostgreSQL generates the wire bytes from SQL literals, without importing our stream.
    sql = CREATE + ";\n"
    if rows:
        values = ",".join(f"(decode('{k.hex()}','hex'),decode('{v.hex()}','hex'))" for k, v in rows)
        sql += f"INSERT INTO pg_temp.kv(k,v) VALUES {values};\n"
    return psql([], (sql+EXPORT+";\n").encode("ascii"))


def to_pg(wire, sqlstate=None):
    # Separate statements in one session. The table disappears on disconnect.
    return psql(["-c", CREATE, "-c", "COPY pg_temp.kv(k,v) FROM STDIN (FORMAT binary)", "-c", EXPORT],
                wire, sqlstate)


def postgres_limits():
    # These constraints are intentionally those of the baseline table.
    # Naxus's bounded API imposes additional limits on otherwise legal COPY data.
    for label, rows in invalid_rows():
        wire = pack(rows)
        if label in ("duplicate", "duplicate-long"):
            to_pg(wire, "23505")
            print("PostgreSQL", label, "23505")
        else:
            require(to_pg(wire) == wire, (label, "PostgreSQL boundary roundtrip"))
            print("PostgreSQL", label, "accepted")
    for label, wire in null_fields():
        to_pg(wire, "23502")
        print("PostgreSQL", label, "23502")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("sdk", type=Path)
    parser.add_argument("--postgres", action="store_true")
    args = parser.parse_args()
    cli = args.sdk.resolve() / "bin/naxus"
    require(pack([]) == EMPTY and pack(PAIR) == KNOWN, "handwritten fixtures")
    cases = list(fixtures())
    oracle = {}
    if args.postgres:
        print(psql(["-At", "-c", "SHOW server_version"], b"").decode().strip(), flush=True)
        postgres_limits()
        for name, rows in cases:
            wire = from_pg(rows)
            require(wire == pack(rows), (name, "PostgreSQL export"))
            oracle[name] = wire
        print("PostgreSQL independent exports", len(oracle), flush=True)
    for profile, flags in [("debug", []), ("release", ["--release"])]:
        for action in ("test", "build"):
            sp.run([cli, action, *flags], cwd=ROOT, check=True)
        exe = ROOT/"out"/profile/"kv-copy"
        for name, rows in cases:
            encoded = native(exe, name, rows)
            wire = oracle[name] if args.postgres else pack(rows)
            require(native(exe, name, rows, wire) == encoded, (name, "roundtrip"))
            if args.postgres:
                require(to_pg(encoded) == wire, (profile, name, "PostgreSQL import"))
        failed_in = failed_out = 0
        for name, raw in malformed():
            native(exe, name, wire=raw, reject=True)
            failed_in += 1
        for name, rows in invalid_rows():
            native(exe, name, rows, reject=True)
            failed_out += 1
        print(profile, "valid", len(cases), "rejected decode", failed_in, "encode", failed_out,
              "PostgreSQL bidirectional", len(oracle), flush=True)


if __name__ == "__main__":
    main()
