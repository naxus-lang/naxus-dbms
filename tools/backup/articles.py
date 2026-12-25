"""Logical article snapshot for trusted local operators. Run from the DBMS root."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
import subprocess as sp

EXE = Path(__file__).resolve().parents[2]/"out/release/kv-bulk"
HEADER = struct.Struct(">4sQQQ")


def snapshot(root):
    p = sp.run([EXE, "tx-view"], cwd=root, input=b"\x03", capture_output=True, check=True)
    ready = next(x for x in map(json.loads, p.stderr.splitlines()) if "ready" in x)
    return (ready["token"], ready["seq"]), p.stdout


def backup(root, path):
    with (root/"tree.nxb").open("rb") as tree:
        magic = tree.read(4)
    if magic not in (b"NXA2", b"NXA3"):
        raise ValueError("expected indexed article table")
    version, rows = snapshot(root)
    payload = HEADER.pack(b"NAB1", *version, len(rows)) + rows
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f:
        f.write(sha256(payload).digest() + payload)
        f.flush()
        os.fsync(f.fileno())
    return version


def restore(path, destination):
    data = path.read_bytes()
    payload = data[32:]
    if len(payload) < HEADER.size or sha256(payload).digest() != data[:32]:
        raise ValueError("incomplete or damaged backup")
    magic, token, seq, size = HEADER.unpack_from(payload)
    rows = payload[HEADER.size:]
    if magic != b"NAB1" or len(rows) != size:
        raise ValueError("bad backup header")
    # Reserve an exclusive envelope. Only table/ is a published restore.
    destination.mkdir(mode=0o700)
    stage = destination/"loading"
    stage.mkdir(mode=0o700)
    sp.run([EXE, "article-load"], input=rows, cwd=stage, capture_output=True, check=True)
    version, actual = snapshot(stage)
    if actual != rows or version[0] == token or version[1] != 0:
        raise ValueError("restore verification failed")
    stage.rename(destination/"table")
    return (token, seq), version


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("backup", "restore"))
    parser.add_argument("source", type=Path)
    parser.add_argument("target", type=Path)
    args = parser.parse_args()
    print((backup if args.action == "backup" else restore)(args.source, args.target))
