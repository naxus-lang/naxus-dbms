"""Crash only a new, isolated PostgreSQL container. No connection to the lab."""
from contextlib import contextmanager
import json
import os
import re
import secrets
import subprocess as sp
import time

from check_tx import ROOT, OLD, NEW, CHANGE, events, fixture, invoke, pack, require, success

DIGEST = "sha256:4ea94de574c17f0372722806c949757050fbb1cd7648410fe45d6bba275cc00e"
COPY = "COPY (SELECT k,v FROM test ORDER BY k) TO STDOUT (FORMAT binary);"


def docker(*args, data=None, check=True):
    p = sp.run(["docker", *args], input=data, capture_output=True, timeout=60)
    if check:
        require(p.returncode == 0, (args[0], p.stderr[:500]))
    return p


def psql(cid):
    return ["exec", "-i", cid, "psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres"]


def sql(cid, command):
    return docker(*psql(cid), data=command.encode("ascii")).stdout


def ready(cid):
    # TCP within the isolated container excludes the temporary initdb server.
    for _ in range(120):
        if docker("exec", cid, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", check=False).returncode == 0:
            return
        time.sleep(0.25)
    raise TimeoutError("PostgreSQL startup")


def restart(cid):
    docker("kill", "--signal=KILL", cid)
    status = docker("inspect", "-f", "{{.State.ExitCode}}", cid).stdout.strip()
    require(status == b"137", ("unexpected shutdown", status))
    docker("start", cid)
    ready(cid)


def literal(data):
    return "decode('" + data.hex() + "','hex')"


def native():
    # Compare both states with the real CLI, including a crash just before publish.
    exe = ROOT/"out/release/kv-tx"
    fault = exe.with_name("kv-tx-fault")
    with fixture(exe, 1) as d:
        trace = events(success(fault, d, CHANGE, 4))
        stop = trace.index(("rename", "pending.4"))+1
    with fixture(exe, 1) as d:
        failed = invoke(fault, d, CHANGE, -9, TX_KILL=stop)
        require(events(failed) == trace[:stop], "Naxus kill")
        success(exe, d, ["recover"], 1)
        invoke(exe, d, ["scan", "../old"])
        success(exe, d, CHANGE, 7)
        success(exe, d, ["recover"], 7)
        invoke(exe, d, ["scan", "../new"])
        old = (d.parent/"old").read_bytes()
        new = (d.parent/"new").read_bytes()
        require((old, new) == (pack(sorted(OLD.items())), pack(sorted(NEW.items()))), "Naxus reference")
        return old, new


def run(cid, old, new):
    ready(cid)
    settings = sql(cid, "SHOW server_version; SHOW fsync; SHOW synchronous_commit; SHOW full_page_writes;")
    require(settings.splitlines()[1:] == [b"on"]*3, settings)
    print(settings.decode().strip(), flush=True)
    sql(cid, "CREATE TABLE test(k bytea PRIMARY KEY, v bytea NOT NULL);")
    rows = ",".join(f"({literal(k)},{literal(v)})" for k, v in OLD.items())
    change = f"""BEGIN;
    UPDATE test SET v={literal(NEW[b'a'])} WHERE k={literal(b'a')};
    DELETE FROM test WHERE k={literal(b'c')};
    INSERT INTO test VALUES ({literal(b'y')},{literal(NEW[b'y'])});
    """
    wait = ("SELECT count(*) FROM pg_stat_activity WHERE application_name='m293_writer'"
            " AND wait_event='PgSleep' AND xact_start IS NOT NULL;")
    for cycle in range(3):
        sql(cid, f"BEGIN; DELETE FROM test; INSERT INTO test VALUES {rows}; COMMIT;")
        require(sql(cid, COPY) == old, "initial rows")
        with sp.Popen(["docker", *psql(cid)], stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE) as writer:
            try:
                writer.stdin.write(("SET application_name='m293_writer';\n"+change+"SELECT pg_sleep(90);\n").encode())
                writer.stdin.flush()
                for _ in range(60):
                    if sql(cid, wait) == b"1\n":
                        break
                    time.sleep(0.1)
                else:
                    raise TimeoutError("open PostgreSQL transaction")
                require(sql(cid, COPY) == old, "other reader saw partial effects")
                restart(cid)
                require(writer.wait(timeout=10) != 0, "writer unexpectedly succeeded")
            finally:
                if writer.poll() is None:
                    writer.kill()
        for _ in range(2):
            require(sql(cid, COPY) == old, "uncommitted changes survived")
        require(sql(cid, change+"COMMIT; SELECT 'ack';") == b"ack\n", "commit acknowledgement")
        restart(cid)
        for _ in range(2):
            require(sql(cid, COPY) == new, "acknowledged changes lost")
        print("cycle", cycle+1, "KILL before/after commit, 2 reads each OK", flush=True)
    return dict(settings=settings.decode().splitlines(), cycles=3, kills=6, bytes=[len(old), len(new)])


@contextmanager
def isolated():
    inspected = docker("image", "inspect", DIGEST, check=False)
    if inspected.returncode != 0:
        inspected = docker("image", "inspect", "postgres:19")
    image = json.loads(inspected.stdout)[0]
    require(DIGEST == image["Id"] or "postgres@"+DIGEST in image["RepoDigests"], "expected pinned lab image")
    # No host ports, bind mounts, external networks, names or shared volumes.
    env = dict(os.environ, POSTGRES_PASSWORD=secrets.token_hex(24))
    cid = sp.check_output(["docker", "run", "-d", "--pull=never", "--network=none", "--cpus=2",
                           "--memory=3g", "-v", "/var/lib/postgresql", "-e", "POSTGRES_PASSWORD",
                           image["Id"]], env=env, timeout=60).decode().strip()
    require(re.fullmatch("[0-9a-f]{64}", cid), "expected fresh container ID")
    try:
        yield cid
    finally:
        docker("rm", "-fv", cid)
        print("isolated container and anonymous volume removed")


def main():
    old, new = native()
    with isolated() as cid:
        result = run(cid, old, new)
        (ROOT/"out/postgres.json").write_text(json.dumps(dict(image=DIGEST, **result), indent=2)+"\n")


if __name__ == "__main__":
    main()
