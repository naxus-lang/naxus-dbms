"""M29.1.3 file and process checks. All writable test paths are temporary."""
import argparse
import array
import fcntl
import os
from pathlib import Path
import shutil
import subprocess as sp
import termios
from tempfile import TemporaryDirectory
import time

from check import (ROOT, EMPTY, KNOWN, PAIR, fixtures, from_pg, invalid_rows, malformed,
                   pack, psql, require, to_pg, total)

STORE = "store.bin"
RAW = "fields.bin"


def build(sdk, project, profile):
    flags = ["--release"] if profile == "release" else []
    sp.run([sdk/"bin/naxus", "build", *flags], cwd=project, check=True, timeout=180)
    return project/"out"/profile/"kv-copy"


def test_sdk(sdk, tmp):
    # Omit the host archives so the compiler links the SDK's own C sources.
    # Only calls inside this temporary runtime are instrumented.
    local = tmp/"sdk"
    shutil.copytree(sdk, local, ignore=shutil.ignore_patterns("libnaxus_host*.a"))
    io = local/"runtime/naxus_io.c"
    text = io.read_text()
    replacements = [
        ("#include <unistd.h>", '#include <unistd.h>\n#include "io_test.h"'),
        ("read(f->fd, out, len)", "test_read(f->fd, out, len, &f->path)"),
        ("write(f->fd, bytes, len > 1048576 ? 1048576 : len)",
         "test_write(f->fd, bytes, len > 1048576 ? 1048576 : len, &f->path)"),
        ("close(fd) < 0) os_error(f, errno)", "test_close(fd, &f->path) < 0) os_error(f, errno)"),
    ]
    for old, new in replacements:
        require(text.count(old) == 1, ("unexpected SDK I/O source", old))
        text = text.replace(old, new)
    io.write_text(text)
    shutil.copyfile(ROOT/"tests/io_test.h", io.parent/"io_test.h")
    project = tmp/"project"
    shutil.copytree(ROOT/"src", project/"src")
    shutil.copyfile(ROOT/"naxus.toml", project/"naxus.toml")
    return local, project


def inputs(d, rows):
    args = []
    for i, (k, v) in enumerate(rows):
        for name, data in [(f"k{i}", k), (f"v{i}", v)]:
            (d/name).write_bytes(data)
            args.append(name)
    return args


def snapshot(d):
    return {p.name: p.read_bytes() for p in d.iterdir() if p.is_file()}


def contents(rows):
    return b"".join(field for row in rows for field in row)


def sizes(rows):
    return b"".join(f"{len(field)}\n".encode() for row in rows for field in row)


def error(op, path):
    return f"{op}\n{path}\n".encode()


def run(exe, d, args, code=0, stdout=b"", trial="", at=0, trace=b""):
    env = dict(os.environ, KV_TEST_IO=trial, KV_TEST_AT=str(at))
    p = sp.run([exe, *args], cwd=d, env=env, capture_output=True, timeout=30)
    require((p.returncode, p.stdout, p.stderr) == (code, stdout, trace),
            (exe, args[:5], trial, at, p.returncode, p.stdout[:100], p.stderr[:250], code, stdout[:100], trace))


def failures(exe):
    rows = total(4102)
    wire = pack(rows)
    for at in (0, 17, 4096, 4100, len(wire)):
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            (d/STORE).write_bytes(wire)
            run(exe, d, ["load", STORE, RAW], 7, error("read", STORE), "read-error", at,
                f"read-error {at}\nclosed {at}\n".encode())
            require(snapshot(d) == {STORE: wire}, ("read", at))
    for at, mode in [(0, "write-error"), (17, "write-error"), (4096, "write-error"),
                     (4100, "write-error"), (7, "zero")]:
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            args = inputs(d, rows)
            (d/"old.bin").write_bytes(KNOWN)
            before = snapshot(d)
            event = "write-zero" if mode == "zero" else mode
            run(exe, d, ["save", STORE, *args], 7, error("write", STORE), mode, at,
                f"{event} {at}\nclosed {at}\n".encode())
            require(snapshot(d) == {**before, STORE: wire[:at]}, (mode, at))
            run(exe, d, ["save", "retry.bin", *args])
            require(snapshot(d) == {**before, STORE: wire[:at], "retry.bin": wire}, ("retry", at))
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        args = inputs(d, rows)
        (d/"old.bin").write_bytes(KNOWN)
        before = snapshot(d)
        run(exe, d, ["save", STORE, *args], 7, error("close", STORE), "close-error",
            trace=b"close-error 4102\n")
        require(snapshot(d) == {**before, STORE: wire}, "late write close")
        run(exe, d, ["save", "retry.bin", *args])
        require(snapshot(d) == {**before, STORE: wire, "retry.bin": wire}, "retry after close")
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d/STORE).write_bytes(wire)
        run(exe, d, ["load", STORE, RAW], 7, error("close", STORE), "close-error",
            trace=b"eof 4102\nclose-error 4102\n")
        require(snapshot(d) == {STORE: wire}, "late read close")
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        args = inputs(d, rows)
        run(exe, d, ["save", STORE, *args], trial="retry",
            trace=b"write-interrupted 0\nclosed 4102\n")
        require((d/STORE).read_bytes() == wire, "interrupted short writes")
        run(exe, d, ["load", STORE, RAW], stdout=sizes(rows), trial="retry",
            trace=b"read-interrupted 0\neof 4102\nclosed 4102\n")
        require((d/RAW).read_bytes() == contents(rows), "interrupted short reads")
    print("I/O errors: read 5, write 5, close 2. EINTR + short I/O: 2 OK", flush=True)


def pipe_load(exe, wire, parts, rows):
    # A second read descriptor observes the bytes waiting in the FIFO
    # without consuming them. Do not send part i+1 until part i was read.
    require(b"".join(parts) == wire and all(parts), "invalid split")
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        os.mkfifo(d/STORE)
        deadline = time.monotonic() + 15
        with os.fdopen(os.open(d/STORE, os.O_RDONLY | os.O_NONBLOCK), "rb", buffering=0) as observer, \
                sp.Popen([exe, "load", STORE, RAW], cwd=d, stdout=sp.PIPE, stderr=sp.PIPE) as proc:
            try:
                with (d/STORE).open("wb", buffering=0) as sink:
                    waiting = array.array("i", [0])
                    for part in parts:
                        require(sink.write(part) == len(part), "short FIFO delivery")
                        while True:
                            fcntl.ioctl(observer, termios.FIONREAD, waiting)
                            if waiting[0] == 0:
                                break
                            require(proc.poll() is None and time.monotonic() < deadline, "FIFO read timeout")
                            time.sleep(.0005)
                        require(not (d/RAW).exists(), "published before EOF")
                stdout, stderr = proc.communicate(timeout=10)
                if rows is None:
                    require((proc.returncode, stdout, stderr) == (2, b"", b"") and not (d/RAW).exists(),
                            ("invalid split", proc.returncode, stdout, stderr))
                else:
                    require((proc.returncode, stdout, stderr) == (0, sizes(rows), b""), (proc.returncode, stdout, stderr))
                    require((d/RAW).read_bytes() == contents(rows), "split bytes")
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()


def splits(exe):
    for wire, rows in [(EMPTY, []), (KNOWN, PAIR)]:
        for at in range(1, len(wire)):
            pipe_load(exe, wire, [wire[:at], wire[at:]], rows)
        pipe_load(exe, wire, [wire[i:i+1] for i in range(len(wire))], rows)
    large = total(4102)
    wire = pack(large)
    for at in (4095, 4096, 4097):
        pipe_load(exe, wire, [wire[:at], wire[at:]], large)
    pipe_load(exe, KNOWN[:-1], [KNOWN[:32], KNOWN[32:-1]], None)
    pipe_load(exe, KNOWN+b"\0", [KNOWN, b"\0"], None)
    print("FIFO: 20 + 44 cuts, 2 byte-at-a-time, 3 around 4096, 2 invalid OK", flush=True)


def roundtrips(exe, postgres):
    count = 0
    for label, rows in fixtures():
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            args = inputs(d, rows)
            source = snapshot(d)
            wire = pack(rows)
            if label == "empty":
                require(wire == EMPTY, "fixed empty")
            if label == "known":
                require(wire == KNOWN, "fixed pair")
            run(exe, d, ["save", STORE, *args])
            require(snapshot(d) == {**source, STORE: wire}, (label, "save"))
            if postgres:
                require(to_pg((d/STORE).read_bytes()) == wire, (label, "PostgreSQL read"))
                (d/"pg.bin").write_bytes(postgres[label])
                run(exe, d, ["load", "pg.bin", "from_pg.bin"], stdout=sizes(rows))
                require((d/"from_pg.bin").read_bytes() == contents(rows), (label, "Naxus read"))
            # Use a clean reader directory containing only the saved file.
            with TemporaryDirectory() as other:
                reader = Path(other)
                (d/STORE).rename(reader/STORE)
                run(exe, reader, ["inspect", STORE], stdout=sizes(rows))
                require(snapshot(reader) == {STORE: wire}, (label, "inspection"))
                run(exe, reader, ["load", STORE, RAW], stdout=sizes(rows))
                require(snapshot(reader) == {STORE: wire, RAW: contents(rows)}, (label, "restore"))
                if rows:
                    for i in sorted({0, len(rows)-1}):
                        key, value = rows[i]
                        (reader/"probe").write_bytes(key)
                        run(exe, reader, ["get", STORE, "probe", f"found{i}"])
                        require((reader/f"found{i}").read_bytes() == value, (label, i))
                missing = b"\3"
                while any(k == missing for k, v in rows):
                    missing += b"\0"
                (reader/"probe").write_bytes(missing)
                run(exe, reader, ["get", STORE, "probe", "missing"], 4)
                require(not (reader/"missing").exists() and (reader/STORE).read_bytes() == wire, label)
        count += 1
    print("fresh process roundtrips and missing keys", count, "PostgreSQL pairs", len(postgres), flush=True)


def rejections(exe):
    bad_reads = bad_saves = 0
    for name, wire in malformed():
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            (d/STORE).write_bytes(wire)
            run(exe, d, ["load", STORE, RAW], 2)
            require(snapshot(d) == {STORE: wire}, (name, "published invalid data"))
        bad_reads += 1
    for name, rows in invalid_rows():
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            args = inputs(d, rows)
            before = snapshot(d)
            run(exe, d, ["save", STORE, *args], 2)
            require(snapshot(d) == before, (name, "created invalid file"))
        bad_saves += 1
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d/STORE).write_bytes(KNOWN)
        (d/RAW).write_bytes(b"previous")
        (d/"key").write_bytes(b"\1")
        (d/"alias").symlink_to(STORE)
        (d/"dangling").symlink_to("uncreated")
        before = snapshot(d)
        for target in (STORE, "alias", "dangling", "key"):
            run(exe, d, ["save", target, "key", RAW], 7, error("openWrite", target))
        run(exe, d, ["load", STORE, RAW], 7, error("openWrite", RAW))
        run(exe, d, ["get", STORE, "key", STORE], 7, error("openWrite", STORE))
        run(exe, d, ["load", "absent", "new"], 7, error("openRead", "absent"))
        run(exe, d, ["save", "new", "key", "absent"], 7, error("openRead", "absent"))
        run(exe, d, ["save", "new", "key"], 1)
        run(exe, d, ["save", "absent/dir"], 7, error("openWrite", "absent/dir"))
        require(snapshot(d) == before and (d/"dangling").is_symlink() and (d/"alias").is_symlink(),
                "changed an existing path")
    print("rejected read", bad_reads, "save", bad_saves, "path and argument cases 10 OK", flush=True)


def concurrent(exe):
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d/"key").write_bytes(b"k")
        writers = {}
        for i in range(8):
            value = bytes([i])*65536
            (d/f"value{i}").write_bytes(value)
            writers[i] = sp.Popen([exe, "save", STORE, "key", f"value{i}"], cwd=d,
                                  stdout=sp.PIPE, stderr=sp.PIPE)
        winners = []
        try:
            for i, proc in writers.items():
                stdout, stderr = proc.communicate(timeout=30)
                if proc.returncode == 0:
                    require(not stdout and not stderr, "unexpected output from winner")
                    winners.append(i)
                else:
                    require((proc.returncode, stdout, stderr) == (7, error("openWrite", STORE), b""),
                            ("unexpected failure", i, proc.returncode, stdout, stderr))
        finally:
            for proc in writers.values():
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        require(len(winners) == 1, ("winners", winners))
        rows = [(b"k", bytes(winners)*65536)]
        require((d/STORE).read_bytes() == pack(rows), "mixed concurrent writes")
        run(exe, d, ["load", STORE, RAW], stdout=sizes(rows))
        require((d/RAW).read_bytes() == contents(rows), "concurrent reload")
    print("8 writers: 1 exact winner and 7 exclusive-create refusals OK", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("sdk", type=Path)
    parser.add_argument("--postgres", action="store_true", help="also exchange files with the running lab server")
    args = parser.parse_args()
    sdk = args.sdk.resolve()
    postgres = {}
    if args.postgres:
        print(psql(["-At", "-c", "SHOW server_version"], b"").decode().strip(), flush=True)
        for name, rows in fixtures():
            postgres[name] = from_pg(rows)
            require(postgres[name] == pack(rows), (name, "PostgreSQL COPY"))
    with TemporaryDirectory() as tmp:
        local, project = test_sdk(sdk, Path(tmp))
        for profile in ("debug", "release"):
            print(profile, "original SDK", flush=True)
            exe = build(sdk, ROOT, profile)
            roundtrips(exe, postgres)
            rejections(exe)
            splits(exe)
            concurrent(exe)
            print(profile, "temporary test SDK", flush=True)
            failures(build(local, project, profile))


if __name__ == "__main__":
    main()
