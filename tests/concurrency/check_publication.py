"""Force process loss at publication boundaries in isolated test-only builds."""
import os
from pathlib import Path
import shutil
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tools.build.build import ROOT, build
from tests.integration.check_bulk import pack, require
from tests.regression.check_reuse import audit

BEFORE = ("written", "data", "head", "ready")
AFTER = ("renamed", "published")
VALUE = b"x"*512


def pairs(lo, hi):
    return [(i.to_bytes(8, "big"), VALUE) for i in range(lo, hi+1)]


def invoke(exe, root, mode, wire=b"", kill=None):
    env = os.environ.copy()
    env.pop("NX_BULK_KILL", None)
    if kill:
        env["NX_BULK_KILL"] = kill
    p = sp.run([exe, mode], input=wire, cwd=root, env=env, capture_output=True, timeout=30)
    expected = -signal.SIGKILL if kill else 0
    require(p.returncode == expected, (exe, mode, kill, p.returncode, p.stderr))
    return p.stdout


def verify(exe, root, mode, kill, split, reuse=False):
    if mode in ("insert", "update", "delete"):
        old = [(k.to_bytes(8, "big"), VALUE) for k in range(2, 8001, 2)]
        delta = 1 if mode == "insert" else 0
        new = [((2*i-delta).to_bytes(8, "big"), b"" if mode == "delete" else b"y"*512)
               for i in range(4000, 0, -2)]
        expected = dict(old)
        for k, v in new:
            if mode == "delete":
                del expected[k]
            else:
                expected[k] = v
        committed = sorted(expected.items())
    else:
        old = pairs(1, 4000)
        new = pairs(4001, 7000)
        committed = old + new if mode == "append" else new
    suffix = "-reuse" if reuse else ("-split" if split else "")
    if mode == "replace":
        mode += suffix
    invoke(exe, root, "load"+suffix, pack(old))
    if reuse:
        # Create holes before injecting faults. The same values are
        # published again so that the expected old rows stay unchanged.
        invoke(exe, root, "update", pack(old))
        require(len((root/"tree.nxb").read_bytes()) > 84, "no retired ranges")
    prior = (root/"tree.nxb").read_bytes()
    invoke(exe, root, mode, pack(new), kill)
    visible = old if kill in BEFORE else committed
    require(((root/"tree.nxb").read_bytes() == prior) == (kill in BEFORE), (mode, kill))
    for _ in range(2):
        require(invoke(exe, root, "scan") == pack(visible), (mode, kill, "wrong root"))
    if reuse:
        audit(root, dict(visible))
    # A much shorter retry must neither expose nor retain the abandoned tail.
    next_row = pairs(8001, 8001)
    invoke(exe, root, "append", pack(next_row))
    require(invoke(exe, root, "scan") == pack(visible+next_row), (mode, kill, "retry"))
    head = (root/"tree.nxb").read_bytes()
    nodes = root/("nodes."+head[4:12].hex())
    require(nodes.stat().st_size == int.from_bytes(head[12:20],"big"), "uncommitted tail")
    if reuse:
        audit(root, dict(visible+next_row))


def legacy(exe, root):
    # The node stream before the first append is the original NXP1/NXB1 file.
    old = pairs(1, 4000)
    new = pairs(4001, 4100)
    invoke(exe, root, "load", pack(old))
    nodes, = root.glob("nodes.*")
    nodes.replace(root/"tree.nxb")
    require(invoke(exe, root, "scan") == pack(old), "legacy read")
    invoke(exe, root, "append", pack(new), "ready")
    require(invoke(exe, root, "scan") == pack(old), "legacy aborted migration")
    invoke(exe, root, "append", pack(new))
    require(invoke(exe, root, "scan") == pack(old+new), "legacy migration")


def check(sdk):
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        shutil.copyfile(ROOT/"naxus.toml", root/"naxus.toml")
        shutil.copytree(ROOT/"src", root/"src")
        build(sdk, project=root, faults=True)
        for profile in ("debug", "release"):
            exe = root/"out"/profile/"kv-bulk"
            for mode in ("append", "replace", "insert", "update", "delete"):
                for point in BEFORE+AFTER:
                    for split,reuse in ((False,False),(True,False),(True,True)):
                        with TemporaryDirectory(dir=root) as d:
                            verify(exe, Path(d), mode, point, split, reuse)
            with TemporaryDirectory(dir=root) as d:
                legacy(exe, Path(d))
            print(profile, "append/replace/insert/update/delete SIGKILL x90 (inline + split + reuse), reopened twice, shorter retry, legacy migration OK")


if __name__ == "__main__":
    check(Path(sys.argv[1]))
