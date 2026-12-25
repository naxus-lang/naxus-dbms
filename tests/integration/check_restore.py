"""M29.7 host snapshot and isolated Ubuntu guest restore."""
from functools import partial
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
from time import monotonic_ns
from unittest.mock import patch

from tests.integration.article_api import api, native, success, FAILED
from tests.integration.check_articles import Native, MAX, row, pack, request
from tests.server import check_server as wire
from tools.backup.articles import backup, restore, snapshot

ALL = [1, MAX, 2, 0]
PUBLIC = [20, 4000, 1, 64]
CHANGE = [1, 1, 96, 7, "00ff"]
LATER = [1, 0, 0, 8, "ff"]
COUNT = 4096


def fixture():
    return [[i, i % 2, i % 97, i, (bytes(range(128))+i.to_bytes(4, "big")).hex()]
            for i in range(1, COUNT+1)]


def expected(items, query=ALL):
    low, high, state, minimum = query
    return sorted((x for x in items if low <= x[0] <= high and x[2] >= minimum
                   and state in (2, x[1])), key=lambda x: (-x[2], x[0]))


def reject(action, error):
    try:
        action()
    except error:
        return
    raise AssertionError("unexpected success")


def faults(path, root):
    data = path.read_bytes()
    reject(lambda: restore(root/"missing", root/"bad"), FileNotFoundError)
    for broken in (data[:-1], data[:80]+bytes([data[80]^1])+data[81:]):
        (root/"broken").write_bytes(broken)
        reject(lambda: restore(root/"broken", root/"bad"), ValueError)
        assert not (root/"bad").exists()
    # Kill after article-load, before verification/publication.
    child = sp.run([sys.executable, "-B", "-m", __spec__.name, "interrupt", path, root/"partial"])
    assert child.returncode == -signal.SIGKILL
    assert (root/"partial/loading/tree.nxb").is_file() and not (root/"partial/table").exists()
    reject(lambda: restore(path, root/"partial"), FileExistsError)
    assert data == path.read_bytes()


def overlapping(root):
    # Hold the real tx-view at its ready notification before requesting the scan.
    nx = Native(root)
    nx.run("article-load", pack([wire.A, wire.B]))
    original = sp.run

    def pause(command, **options):
        if command[-1] != "tx-view":
            return original(command, **options)
        with sp.Popen(command, cwd=root, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE) as view:
            line = view.stderr.readline()
            info = json.loads(line)
            v = info["token"], info["seq"]
            assert api(partial(native, nx), "update", CHANGE, v, False) == success((v[0], 1), [])
            data, log = view.communicate(options["input"], timeout=20)
            result = sp.CompletedProcess(command, view.returncode, data, line+log)
            result.check_returncode()
            return result

    with wire.server(nx), patch.object(sp, "run", pause):
        old = backup(root, root/"pinned")
    assert old[1] == 0 and snapshot(root)[0] == (old[0], 1)
    taken, _ = restore(root/"pinned", root/"copy")
    assert taken == old and snapshot(root/"copy/table")[1] == pack([wire.A, wire.B])
    print("pinned NXA2 before concurrent update OK")


def source(path):
    if path.name == "run1":
        with TemporaryDirectory(dir="/private/tmp") as directory:
            overlapping(Path(directory))
    items = fixture()
    with TemporaryDirectory(dir="/private/tmp") as tmp:
        nx = Native(Path(tmp))
        nx.run("article-load", pack(row(*x[:4], bytes.fromhex(x[4])) for x in items))
        backend = partial(native, nx)
        with wire.server(nx):
            v = nx.view()[0]
            assert api(backend, "update", CHANGE, v, False) == success((v[0], 1), [])
            items[0] = CHANGE
            start = monotonic_ns()
            taken = backup(nx.root, path)
            elapsed = monotonic_ns()-start
            assert taken == (v[0], 1)
            assert api(backend, "search", ALL) == success(taken, expected(items))
            assert api(backend, "update", LATER, taken, False) == success((v[0], 2), [])
            assert api(backend, "get", [1]) == success((v[0], 2), [LATER])
        reject(lambda: backup(nx.root, path), FileExistsError)
        reject(lambda: restore(path, nx.root), FileExistsError)
        assert snapshot(nx.root)[0] == (v[0], 2)
        assert all(key not in path.read_bytes() for key in (wire.READ, wire.WRITE))
        print(path.name, COUNT, path.stat().st_size, "backup_ms", elapsed/1e6, flush=True)
        if path.name == "run1":
            faults(path, nx.root)
            # Check actual previous credentials locally. Never ship them to the guest.
            _, new = restore(path, nx.root/"other")
            other = Native(nx.root/"other/table")
            old_read, old_write = wire.READ, wire.WRITE
            with patch.object(wire, "READ", secrets.token_bytes(32)), \
                    patch.object(wire, "WRITE", secrets.token_bytes(32)), wire.server(other):
                wire.call(other, wire.ALL, 1, key=old_read)
                wire.call(other, wire.edit(7, new, wire.D), 1, key=old_write)
                wire.call(other, wire.ALL, 0, wire.version(new)+wire.encoded(
                    [row(*x[:4], bytes.fromhex(x[4])) for x in expected(items)]), key=wire.READ)
            print("damage, interruption, overwrite and previous credentials OK")


def guest(path):
    items = fixture()
    items[0] = CHANGE
    ordered = expected(items)
    with TemporaryDirectory(dir="/tmp") as tmp:
        dest = Path(tmp)/"restore"
        nx = Native(dest/"table")
        backend = partial(native, nx)
        start = monotonic_ns()
        taken, v = restore(path, dest)
        loaded = monotonic_ns()
        with wire.server(nx):
            listening = monotonic_ns()
            assert api(backend, "search", ALL) == success(v, ordered)
            ready = monotonic_ns()
            assert taken[1] == 1 and v[1] == 0
            assert api(backend, "search", PUBLIC) == success(v, expected(items, PUBLIC))
            _, _, logs = nx.view(request(0, *PUBLIC))
            assert any(x.get("plan") == "public" for x in logs)
            for old in ((taken[0], 0), taken):
                change = CHANGE if old[1] == 0 else LATER
                assert api(backend, "update", change, old, False) == FAILED
            assert api(backend, "search", ALL) == success(v, ordered)
            new = v[0], 1
            assert api(backend, "update", LATER, v, False) == success(new, [])
        items[0] = LATER
        with wire.server(nx):
            assert api(backend, "search", ALL) == success(new, expected(items))
            assert api(backend, "search", PUBLIC) == success(new, expected(items, PUBLIC))
            assert api(backend, "update", LATER, v, False) == FAILED
        print(path.name, "load/listen/read/total_ms",
              *[round(ns/1e6, 3) for ns in (loaded-start, listening-loaded, ready-listening, ready-start)])


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires assertions")
    mode, file = sys.argv[1:3]
    if mode == "interrupt":
        with patch("tools.backup.articles.snapshot", lambda _: os.kill(os.getpid(), signal.SIGKILL)):
            restore(Path(file), Path(sys.argv[3]))
    else:
        {"source": source, "guest": guest}[mode](Path(file))
