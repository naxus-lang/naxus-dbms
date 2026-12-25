"""Local, isolated M29.6 protocol, cancellation and crash checks (no benchmarks)."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import struct
import subprocess as sp
from tempfile import TemporaryDirectory, TemporaryFile
import time

from tools.build.build import ROOT, build
from tests.integration.check_articles import Native, pack, request, row

READ, WRITE, BAD = (secrets.token_bytes(32) for _ in range(3))
A = row(1, 1, 20, 1, b"first")
B = row(2, 0, 96, 2, b"hidden")
C = row(3, 1, 20, 3, bytes(range(256))*2)
D = row(1, 1, 60, 4, b"changed")
ALL = b"\x05"+request(0, state=2)[2:]


def version(v):
    return struct.pack(">QQ", *v)


def edit(op, v, item):
    return bytes([op])+version(v)+item[0]+(item[1] if op != 8 else b"")


def encoded(items):
    return b"".join(k+v[:6]+struct.pack(">H", len(v)-6)+v[6:] for k, v in items)


def frame(data):
    return struct.pack(">I", len(data))+data


def wait_for(predicate):
    limit = time.monotonic()+8
    while not predicate():
        assert time.monotonic() < limit, "worker timed out"
        time.sleep(.005)


@contextmanager
def table(profile="release"):
    with TemporaryDirectory(dir="/private/tmp") as root:
        nx = Native(Path(root), profile)
        nx.run("article-load", pack([A, B]))
        yield nx, nx.view()[0]


@contextmanager
def server(nx, exe=None, **settings):
    path = nx.root/"article.sock"
    if path.is_socket():
        path.unlink()
    with TemporaryFile() as log:
        p = sp.Popen([exe or nx.exe, "article-server"], cwd=nx.root, stdin=sp.PIPE,
                     stdout=log, stderr=log, env={**os.environ, **settings})
        try:
            p.stdin.write(READ+WRITE)
            p.stdin.close()
            wait_for(lambda: p.poll() is not None or
                     path.is_socket())
            assert p.poll() is None, "listener failed"
            yield
        finally:
            if p.poll() is None:
                p.terminate()
            p.wait(timeout=5)
            log.seek(0)
            data = log.read()
            assert all(key not in data for key in (READ, WRITE, BAD))


def start(nx, data, key=WRITE):
    p = sp.Popen([nx.exe, "article-client"], cwd=nx.root, stdin=sp.PIPE,
                 stdout=sp.PIPE, stderr=sp.PIPE)
    p.stdin.write(key+data)
    p.stdin.close()
    p.stdin = None
    return p


def finish(p, status, expected=b""):
    out, err = p.communicate(timeout=15)
    assert p.returncode == status and out == expected and not err, (
        status, p.returncode, len(expected), len(out), len(err))


def call(nx, data, status, expected=b"", key=WRITE):
    finish(start(nx, data, key), status, expected)


def verify(nx, v, items):
    assert nx.view(request(0, state=2))[:2] == (v, pack(items))
    call(nx, ALL, 0, version(v)+encoded(items), READ)


def connect(nx):
    s = socket.socket(socket.AF_UNIX)
    s.settimeout(5)
    s.connect(str(nx.root/"article.sock"))
    return s


def receive(s):
    data = bytearray()
    while True:
        try:
            part = s.recv(4096)
        except ConnectionResetError:
            break
        if not part:
            break
        data.extend(part)
    return data


def protocol(nx, v):
    change = edit(6, v, C)
    for key in (READ, BAD):
        call(nx, change, 1, key=key)
    call(nx, ALL, 1, key=BAD)
    call(nx, edit(6, v, A), 1)
    call(nx, edit(7, v, C), 1)
    call(nx, edit(8, v, C), 1)
    call(nx, edit(7, v, row(1, 1, 97)), 1)
    call(nx, edit(7, (v[0]^1, v[1]), D), 1)
    call(nx, ALL[:-1], 1)
    rejected = frame(b"\1")
    for data in (frame(ALL), frame(READ+b"\x09"), struct.pack(">I", 572),
                 frame(WRITE+edit(7, v, D))+frame(WRITE+change)):
        with connect(nx) as s:
            s.sendall(data)
            assert receive(s) == rejected
    for n in (1, 3, 19, -1):
        with connect(nx) as s:
            s.sendall(frame(WRITE+change)[:n])
            s.shutdown(socket.SHUT_WR)
            assert receive(s) == rejected
    with connect(nx) as slow:
        slow.sendall(frame(WRITE+change)[:18])
        with connect(nx) as s:
            for byte in frame(READ+ALL):
                s.sendall(bytes([byte]))
            assert receive(s) == frame(b"\0"+version(v)+encoded([B, A]))
    verify(nx, v, [B, A])
    for op, item, items in [(6, C, [B, A, C]), (7, D, [B, D, C]), (8, B, [D, C])]:
        data = edit(op, v, item)
        v = v[0], v[1]+1
        call(nx, data, 0, version(v))
        call(nx, data, 1)
        verify(nx, v, items)
    query = b"\5"+request(0, 1, 3, 1, 60)[2:]
    call(nx, query, 0, version(v)+encoded([D]), READ)


def malformed_ack(nx, v):
    # Isolated peer sends complete but inconsistent acknowledgements.
    with socket.socket(socket.AF_UNIX) as listener:
        listener.settimeout(5)
        listener.bind(str(nx.root/"article.sock"))
        listener.listen()
        for ack in ((v[0]^1, 1), v, (v[0], 2)):
            data = edit(7, v, D)
            p = start(nx, data)
            conn, _ = listener.accept()
            with conn:
                conn.settimeout(5)
                expected = frame(WRITE+data)
                assert conn.recv(len(expected), socket.MSG_WAITALL) == expected
                conn.sendall(frame(bytes(1)+version(ack)))
            finish(p, 2)


def instrument(root):
    # Only the temporary build gets barriers. Never replace fsync.
    shutil.copytree(ROOT/"src", root/"src")
    shutil.copy(ROOT/"naxus.toml", root)
    shutil.copytree(ROOT/"examples", root/"examples")

    def patch(name, old, new):
        path = root/name
        s = path.read_text()
        assert s.count(old) == 1, name
        path.write_text(s.replace(old, new))

    patch("src/platform/common/io.c", '#include "src/engine/transaction/sync-order.h"', '''
static int target_sync;
static void barrier(const char *point) {
    const char *pause_at=getenv("PAUSE_AT");
    if (!pause_at || strcmp(pause_at,point)) return;
    int fd=open("waiting",O_CREAT|O_EXCL|O_WRONLY,0600);
    if (fd<0) return;
    close(fd);
    alarm(25);
    while (access("resume",F_OK)) usleep(1000);
    alarm(0);
}
#include "src/engine/transaction/sync-order.h"''')
    patch("src/engine/snapshot/session.h", "if (pinned) cursor = original;",
          'if (session==TX_VIEW) barrier("view");\n    if (pinned) cursor = original;')
    patch("src/server/cancellation/interrupt.h", "if (interrupted()) exit(1);",
          'barrier("before");\n    if (interrupted()) exit(1);')
    patch("src/server/cancellation/interrupt.h", 'barrier("before");', """
    barrier("before");
    if (getenv("PAUSE_AT") && !strcmp(getenv("PAUSE_AT"),"before")) {
        alarm(5);
        while (!interrupted()) usleep(1000);
        alarm(0);
    }""")
    patch("src/server/cancellation/interrupt.h", "logging_started=1;", "logging_started=1; target_sync=1;")
    patch("src/engine/transaction/sync-order.h", "    do r = fsync(fd);", '''    if (target_sync) barrier("sync");
    if (target_sync) boundary("sync-enter");
    do r = fsync(fd);''')
    patch("src/engine/transaction/sync-order.h", "    int saved = errno;", """
    if (target_sync && getenv("FAIL_SYNC")) { errno=EIO; r=-1; }
    int saved = errno;""")
    for point in ("reply-before", "reply-part"):
        patch("src/server/response/reply.h", f'boundary("{point}");',
              f'barrier("{point}"); boundary("{point}");')
    build(ROOT/".work/sdk", project=root, source=root, faults=True)
    return root/"out/release/kv-bulk"


def overlapping(exe):
    for drop in (False, True):
        with table() as (nx, v), server(nx, exe, PAUSE_AT="view"):
            reader = start(nx, ALL, READ)
            wait_for((nx.root/"waiting").exists)
            if drop:
                reader.kill()
                reader.wait()
            call(nx, edit(7, v, D), 0, version((v[0], 1)))
            (nx.root/"resume").touch()
            if not drop:
                finish(reader, 0, version(v)+encoded([B, A]))
            verify(nx, (v[0], 1), [B, D])


def released(nx):
    fd = os.open(nx.root, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False
    finally:
        os.close(fd)


def timeout_and_conflict(exe):
    with table() as (nx, v), server(nx, exe, PAUSE_AT="sync"):
        change = edit(7, v, D)
        p = start(nx, change)
        wait_for((nx.root/"waiting").exists)
        call(nx, edit(8, v, B), 1)
        finish(p, 2)
        (nx.root/"resume").touch()
        wait_for(lambda: released(nx))
        call(nx, change, 1)
        verify(nx, (v[0], 1), [B, D])
    with table() as (nx, v), server(nx, exe, FAIL_SYNC="1"):
        call(nx, edit(7, v, D), 2)
        wait_for(lambda: released(nx))
        verify(nx, (v[0], 1), [B, D])


def cancellation(exe):
    for point in ("before", "sync", "reply-before", "reply-part"):
        for drop in (False, True):
            with table() as (nx, v), server(nx, exe, PAUSE_AT=point):
                change = edit(7, v, D)
                client = start(nx, change)
                wait_for((nx.root/"waiting").exists)
                if drop:
                    client.kill()
                    client.wait()
                else:
                    client.send_signal(signal.SIGINT)
                (nx.root/"resume").touch()
                committed = point != "before"
                if not drop:
                    finish(client, 0 if committed else 1, version((v[0], 1)) if committed else b"")
                # A disconnected worker can still hold the directory lock.
                wait_for(lambda: released(nx))
                verify(nx, (v[0], int(committed)), [B, D if committed else A])


def crashes(exe):
    for point in ("tx-staged", "wal-half", "sync-enter", "wal-sync", "published",
                  "reply-before", "reply-part"):
        with table() as (nx, v):
            change = edit(7, v, D)
            with server(nx, exe, NX_BULK_KILL=point):
                call(nx, change, 2)
            committed = point not in ("tx-staged", "wal-half")
            with server(nx):
                after = (v[0], int(committed))
                rows = [B, D if committed else A]
                call(nx, ALL, 0, version(after)+encoded(rows), READ)
                verify(nx, after, rows)
                if committed:
                    call(nx, change, 1)
                    verify(nx, after, rows)
            print(point, "unknown, recovered seq", after[1])


if __name__ == "__main__":
    for profile in ("debug", "release"):
        with table(profile) as (nx, v):
            call(nx, edit(7, v, D), 1)
            malformed_ack(nx, v)
            for credentials in (READ, READ+READ):
                bad = sp.run([nx.exe, "article-server"], input=credentials, cwd=nx.root,
                             capture_output=True, timeout=5)
                assert bad.returncode == 1 and not bad.stdout and not bad.stderr
            with server(nx):
                protocol(nx, v)
        print(profile, "authentication, framing, CRUD, ordering, stale generation OK")
    with TemporaryDirectory() as tmp:
        exe = instrument(Path(tmp))
        overlapping(exe)
        print("pinned and disconnected readers OK")
        cancellation(exe)
        print("SIGINT and disconnect at four boundaries OK")
        crashes(exe)
        timeout_and_conflict(exe)
        print("writer conflict, timeout and lost sync acknowledgement OK")
