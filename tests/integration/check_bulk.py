"""Independent COPY fixtures, differential range queries, publication and corruption."""
from bisect import bisect_left, bisect_right
import json
from pathlib import Path
from random import Random
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
import time
import zlib

HERE = Path(__file__).resolve().parents[2]
from research.codec.check import EMPTY, KNOWN, fixtures, malformed, pack, require


def split_output(run, root):
    # The first 48 rows fill one leaf. With the COPY header they stop one
    # byte short of the 1 MiB stdout buffer. Even one early row is visible.
    cap = 128 * 1024
    frame, extra = divmod(1024 * 1024 - 1 - len(EMPTY[:-2]), 48)
    def key(i):
        return i.to_bytes(4, "big")
    rows = [(key(i), bytes([i+1]) * (frame + (i < extra) - 14)) for i in range(48)]
    left = [(key(0), key(47))]
    prefix = pack(rows)[:-2]
    require(len(prefix) == 1024 * 1024 - 1, "stdout boundary")

    # The CRC needs four temporary bytes beyond the two COPY tuples.
    # Cover an exact fit with the CRC, one byte too many, and either side
    # of the point where even the tuples alone need a flush.
    pairs = []
    for total in (cap-4, cap-3, cap, cap+1):
        i = len(rows)
        pairs.append((i, total))
        for n in (65536, total - 65536 - 28, 17):
            rows.append((key(len(rows)), bytes([len(rows)+1]) * n))
        require(len(pack(rows[i:i+2])) - len(EMPTY) == total, "tuple boundary")
    rows.append((key(len(rows)), b""))
    data = pack(rows)
    run("replace", data)
    info = run("scan", expected=data)
    require(info["leaves"] == 2, info)
    requests = [(key(46), key(50))] + [(key(i), key(i+1)) for i, _ in pairs]
    expected = pack((k, v) for lo, hi in requests for k, v in rows if lo <= k <= hi)
    run("select", pack(requests), expected=expected)

    # End a request stream without its trailer to observe the same failure
    # exit with only the completed leaf, then with one extra verified row.
    before = run("select", pack(left)[:-2], 2)
    after = run("select", pack(left + [(key(48), key(48))])[:-2], 2)
    require(prefix.startswith(before) and pack(rows[:49])[:-2].startswith(after)
            and len(before) < len(after), "an early flush must be observable")
    head = root/"tree.nxb"
    original = head.read_bytes()
    tree = root/("nodes." + original[4:12].hex())
    source = tree.read_bytes()
    for i, total in pairs:
        # On an overflow the first tuple may leave slot 37 only AFTER
        # validating the second. A full pair must also stay pending until
        # a third tuple that would cause a flush has passed its own CRC.
        targets = (i+1, i+2) if total <= cap else (i+1,)
        for at in targets:
            value = rows[at][1]
            record = value + zlib.crc32(value).to_bytes(4, "big")
            crc = source.index(record) + len(value)
            damaged = source[:crc] + bytes([source[crc] ^ 1]) + source[crc+1:]
            tree.write_bytes(damaged)
            run("select", pack(left + [(key(i), key(i+2))]), 2, expected=before)
            if i == 48:
                run("scan", code=2, expected=before)
            require(tree.read_bytes() == damaged and head.read_bytes() == original,
                    ("failed read changed storage", total, at))
    tree.write_bytes(source)
    run("scan", expected=data)


def check(exe, root, split):
    head = root/"tree.nxb"

    def run(mode, data=b"", code=0, expected=None):
        if split and mode in ("load", "replace"):
            mode += "-split"
        p = sp.run([exe, mode], input=data, cwd=root, capture_output=True, timeout=30)
        require(p.returncode == code, (mode, code, p.returncode, p.stderr))
        if expected is not None:
            require(p.stdout == expected, (mode, len(p.stdout), len(expected)))
        return json.loads(p.stderr) if not code else p.stdout

    run("scan", code=7)
    run("append", EMPTY, 7)
    run("replace", EMPTY, 7)
    run("load", EMPTY)
    run("load", KNOWN, 10)
    run("scan", expected=EMPTY)
    run("select", KNOWN, 2)  # Empty upper bound in the second request.
    run("append", KNOWN)
    run("append", EMPTY)
    run("scan", expected=KNOWN)
    run("select", EMPTY, expected=EMPTY)
    run("select", pack([(b"b", b"a")]), 2)
    run("select", pack([(b"a", b"b"*257)]), 2)
    run("append", KNOWN, 5)
    # Fail after writing many leaves beyond the published end. Never publish a partial batch.
    batch = [(bytes([i]), bytes(2048)) for i in range(3, 161)]
    run("append", pack(batch + batch[-1:]), 5)
    run("append", pack(batch)[:-1], 2)
    run("scan", expected=KNOWN)
    run("replace", pack([(b"b", b""), (b"a", b"")]), 5)
    bad = 0
    for label, data in malformed():
        if label in {"count-limit", "size-limit"}:
            run("replace", data)
            run("scan", expected=data)
            run("replace", KNOWN)
        else:
            run("replace", data, 5 if label.startswith("duplicate") else 2)
            bad += 1
    run("scan", expected=KNOWN)
    require(not list(root.glob(".bulk.*")), "abandoned on normal rejection")

    for label, values in fixtures():
        data = pack(sorted(values))
        run("replace", data)
        run("scan", expected=data)
    biggest = pack([(bytes(256), bytes(65536))])
    run("replace", biggest)
    run("scan", expected=biggest)
    if split:
        split_output(run, root)

    # Cross both fanout limits (including exactly full final nodes).
    small = [(i.to_bytes(4, "big"), b"") for i in range(1, 16514)]
    width = 48 if split else 128
    # A valid checksum must not hide malformed COPY fields or slot limits.
    for count in (2, width+1):
        rows = pack(small[:count])
        run("replace", rows)
        original_head = head.read_bytes()
        path = root/("nodes." + original_head[4:12].hex())
        source = path.read_bytes()
        start = int.from_bytes(source[-36:-28], "big")
        node = source[start:-52]
        require(int.from_bytes(node[4:8], "big") == int(count > 2), "root level")
        end = int.from_bytes(node[12:16], "big")
        cases = [(end+4, 4, 15), (end+4, 4, end+1)]
        if count == 2:
            # Two columns, a four-byte key and an empty value or a 12-byte extent.
            # Keep the valid low bits of the column count and key length.
            cases.extend([(16, 2, 1), (18, 4, 0), (18, 4, 257),
                          (16, 2, 0x8002), (18, 4, 0x80000004),
                          (26, 4, 65537), (26, 4, 1)])
        else:
            cases.append((16, 4, 5))  # The branch extent no longer fits.
        for at, size, value in cases:
            block = bytearray(node)
            block[at:at+size] = value.to_bytes(size, "big")
            block[-4:] = zlib.crc32(block[:-4]).to_bytes(4, "big")
            damaged = source[:start] + block + source[-52:]
            path.write_bytes(damaged)
            run("scan", code=2)
            run("select", pack([(small[0][0], small[count-1][0])]), 2)
            require(path.read_bytes() == damaged and head.read_bytes() == original_head,
                    "rejected read modified the tree")
        # Equal and descending neighbors inside a leaf and across its boundary.
        # Changing the last key of the left leaf leaves both separators valid.
        if count == 2:
            leaf, length = start, len(node)
            targets = (1, 0)
        else:
            leaf = int.from_bytes(node[24:32], "big")
            length = int.from_bytes(node[32:36], "big")
            targets = (width+1, width+2)
        block = bytearray(source[leaf:leaf+length])
        last = int.from_bytes(block[-8:-4], "big") + 6
        require(block[last:last+4] == small[1 if count == 2 else width-1][0], "last key")
        edits = [(last, target) for target in targets]
        if count > 2:
            # A scan sees this offset as the preceding record's limit.
            # The first binary-search probe sees it as the record start.
            slot = int.from_bytes(block[12:16], "big") + (width//2)*4
            edits.append((slot, int.from_bytes(block[slot:slot+4], "big") | 0x80000000))
        for at, target in edits:
            block = bytearray(source[leaf:leaf+length])
            block[at:at+4] = target.to_bytes(4, "big")
            block[-4:] = zlib.crc32(block[:-4]).to_bytes(4, "big")
            damaged = source[:leaf] + block + source[leaf+length:]
            path.write_bytes(damaged)
            run("scan", code=2)
            run("select", pack([(b"\x00", b"\xff")]), 2)
            require(path.read_bytes() == damaged and head.read_bytes() == original_head,
                    "invalid key order or slot changed the tree")
        path.write_bytes(source)
        run("scan", expected=rows)

    run("replace", EMPTY)
    last = 0
    for stop, height in ((width, 1), (width+1, 2), (width*128, 2), (width*128+1, 3), (16513, 3)):
        m = run("append", pack(small[last:stop]))
        require(m["levels"] == height and m["rows"] == stop, m)
        run("scan", expected=pack(small[:stop]))
        last = stop

    rng = Random(294)
    keys = sorted({rng.randbytes(rng.randrange(1, 257)) for _ in range(10000)} |
                  {b"a", b"ab", b"abc", b"\x00\x00", b"\xff\xff"})
    values = [(key, rng.randbytes(rng.randrange(2049))) for key in keys]
    data = pack(values)
    m = run("replace", pack(values[:7000]))
    require(m["levels"] >= 3, m)
    for first in range(7000, len(keys), 500):
        run("append", pack(values[first:first+500]))
    run("scan", expected=data)
    ranges = [(x, x) for x in keys[::11]+[b"\0", b"\xff"*256]]
    ranges += [(b"a", b"abc"), (keys[0], keys[0]+b"\0")]
    for _ in range(150):
        i = rng.randrange(len(keys))
        ranges.append((keys[i], keys[min(i+rng.randrange(100), len(keys)-1)]))
    expected = pack(row for lo, hi in ranges for row in values[bisect_left(keys, lo):bisect_right(keys, hi)])
    run("select", pack(ranges), expected=expected)
    point = run("select", pack([(keys[-1], keys[-1])]), expected=pack(values[-1:]))
    require(point["reads"] == point["levels"]+1+int(split), point)

    raw = head.read_bytes()
    require(len(raw) == 32 and raw[:4] == b"NXH1", raw[:4])
    tree = root/("nodes." + raw[4:12].hex())
    require(tree.stat().st_size == int.from_bytes(raw[12:20],"big"), "length")
    for damaged in (raw[:-1], raw+b"!", raw[:5]+bytes([raw[5] ^ 1])+raw[6:]):
        head.write_bytes(damaged)
        run("scan", code=2)
        run("append", EMPTY, 2)
    head.write_bytes(raw)
    old = tree.read_bytes()
    if split:
        require(int.from_bytes(old[-48:-44],"big") == 2, "version")
        with tree.open("r+b") as f:
            f.write(bytes([old[0]^1]))
        run("select", pack([(keys[0],keys[0])]), 2)
        tree.write_bytes(old)
    for index in (0, len(old)//2, len(old)-53, len(old)-1):
        with tree.open("r+b") as f:
            f.seek(index)
            f.write(bytes([old[index] ^ 1]))
        run("scan", code=2)
        if index >= len(old)-53:
            run("append", EMPTY, 2)
        with tree.open("r+b") as f:
            f.seek(index)
            f.write(old[index:index+1])
    # Recompute the CRC so that both node and footer bounds are exercised.
    root_at = int.from_bytes(old[-36:-28], "big")
    root_end = int.from_bytes(old[root_at+12:root_at+16], "big")
    for start, end, at, size, value in (
        (root_at, len(old)-52, 8, 4, 129),
        (root_at, len(old)-52, root_end, 4, 15),
        (len(old)-52, len(old), 4, 4, 3),
        (len(old)-52, len(old), 8, 4, 16),
        (len(old)-52, len(old), 16, 8, (1 << 64)-1),
        (len(old)-52, len(old), 24, 8, len(values)+1),
    ):
        block = bytearray(old[start:end])
        block[at:at+size] = value.to_bytes(size, "big")
        block[-4:] = zlib.crc32(block[:-4]).to_bytes(4, "big")
        with tree.open("r+b") as f:
            f.seek(start)
            f.write(block)
        run("scan", code=2)
        with tree.open("r+b") as f:
            f.seek(start)
            f.write(old[start:end])
    tree.write_bytes(old[:-1])
    run("scan", code=2)
    tree.write_bytes(old)

    # A reader must stay on the previous root even as the same inode grows.
    with sp.Popen([exe, "scan"], cwd=root, stdout=sp.PIPE, stderr=sp.PIPE) as pinned:
        try:
            prefix = pinned.stdout.read(64)
            appended = [(b"\xff"*256, b"value")]
            run("append", pack(appended))
            require(tree.read_bytes().startswith(old), "changed a committed byte")
            require(prefix+pinned.stdout.read() == data and pinned.wait(timeout=10) == 0, "append pin")
            run("scan", expected=pack(values+appended))
        finally:
            if pinned.poll() is None:
                pinned.kill()
    run("replace", data)
    with sp.Popen([exe, "replace-split" if split else "replace"], cwd=root, stdin=sp.PIPE, stderr=sp.PIPE) as writer:
        try:
            writer.stdin.write(data[:1024*1024])
            writer.stdin.flush()
            for _ in range(200):
                if len(list(root.glob("nodes.*"))) > 1:
                    break
                time.sleep(.005)
            run("append", EMPTY, 9)
            run("scan", expected=data)
        finally:
            writer.kill()
            writer.wait(timeout=5)
    run("scan", expected=data)
    with sp.Popen([exe, "scan"], cwd=root, stdout=sp.PIPE, stderr=sp.PIPE) as reader:
        try:
            prefix = reader.stdout.read(64)
            run("replace", KNOWN)
            rest = reader.stdout.read()
            require(reader.wait(timeout=15) == 0 and prefix+rest == data, "mixed snapshots")
        finally:
            if reader.poll() is None:
                reader.kill()
    run("scan", expected=KNOWN)
    print(exe.parent.name, "split" if split else "inline", "OK", bad, "rejected streams,", len(ranges), "queries,",
          len(keys), "binary keys, splits, CRC, truncation, lock, kill, pinned reader")


if __name__ == "__main__":
    for profile in ("debug", "release"):
        for split in (False, True):
            with TemporaryDirectory() as d:
                check(HERE/"out"/profile/"kv-bulk", Path(d), split)
