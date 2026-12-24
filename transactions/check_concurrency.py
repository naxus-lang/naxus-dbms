"""M29.4. Stop real readers and writers at known boundaries; audit all outcomes."""
from contextlib import contextmanager
import json
import os
import signal
import subprocess as sp
import time

from check_tx import (ROOT, OLD, NEW, CHANGE, crashes, fixture, image, invoke,
                      pack, require, success, verify)

COMMIT = ["commit", *CHANGE[1:]]
BUDGETS = (4096, 8192, 16384)


@contextmanager
def paused(fault, d, command, point):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("KV_TEST_", "TX_"))}
    with sp.Popen([fault, *command], cwd=d, env=dict(env, TX_PAUSE=point),
                  stdout=sp.PIPE, stderr=sp.PIPE) as child:
        try:
            deadline = time.monotonic()+10
            while True:
                pid, status = os.waitpid(child.pid, os.WNOHANG | os.WUNTRACED)
                if pid:
                    if not os.WIFSTOPPED(status):
                        child.returncode = os.waitstatus_to_exitcode(status)
                        raise AssertionError((point, command, child.returncode, child.communicate()))
                    require(os.WSTOPSIG(status) == signal.SIGSTOP, point)
                    break
                require(time.monotonic() < deadline, ("no stop", point, command))
                time.sleep(0.001)
            yield child
            require(child.returncode is not None, ("missing resume", point))
        finally:
            if child.returncode is None:
                child.kill()
                child.communicate(timeout=5)


def finish(child, generation=None, code=0):
    child.send_signal(signal.SIGKILL if code == -signal.SIGKILL else signal.SIGCONT)
    stdout, stderr = child.communicate(timeout=10)
    expected = b"" if generation is None else f"{generation}\n".encode()
    require(child.returncode == code and stdout == expected,
            (child.args, code, child.returncode, expected, stdout, stderr[-300:]))


def view(exe, d, generation, state):
    success(exe, d, ["view", "scan", "../out"], generation)
    out = d.parent/"out"
    require(out.read_bytes() == pack(sorted(state.items())), ("view", generation))
    out.unlink()


def snapshots(exe, fault, budget):
    with fixture(exe, 1, budget) as d:
        base = d.parent
        (base/"original-a").write_bytes(OLD[b"a"])
        (base/"original-c").write_bytes(OLD[b"c"])
        restore = ["commit", "4", "delete", "../y", "add", "../c", "../original-c",
                   "replace", "../a", "../original-a"]
        # Two handles share generation 1. A third captures generation 4.
        scans = ["view", "scan", "../s1", "scan", "../s2", "get", "../c", "../deleted"]
        points = ["view", "get", "../a", "../k1", "get", "../a", "../k2", "scan", "../s3"]
        later = ["view", "scan", "../s4", "get", "../y", "../inserted", "scan", "../s5"]
        with paused(fault, d, scans, "read") as first, paused(fault, d, points, "read") as second:
            require((base/"s1").exists() and not (base/"s2").exists(), "first read barrier")
            with paused(fault, d, COMMIT, "prepared") as writer:
                view(exe, d, 1, OLD)
                invoke(exe, d, ["view", "get", "../y", "../missing"], 4)
                finish(writer, 4)
            view(exe, d, 4, NEW)
            invoke(exe, d, ["view", "get", "../c", "../missing"], 4)
            with paused(fault, d, later, "read") as third:
                success(exe, d, restore, 7)
                view(exe, d, 7, OLD)
                # The bytes are identical to the original snapshot. Its token is stale.
                invoke(exe, d, COMMIT, 10)
                finish(second, 1)
                finish(third, 4)
                finish(first, 1)
        for path in ("s1", "s2", "s3"):
            require((base/path).read_bytes() == pack(sorted(OLD.items())), path)
        for path in ("s4", "s5"):
            require((base/path).read_bytes() == pack(sorted(NEW.items())), path)
        for name, expected in (("k1", OLD[b"a"]), ("k2", OLD[b"a"]),
                               ("deleted", OLD[b"c"]), ("inserted", NEW[b"y"])):
            require((base/name).read_bytes() == expected, name)
        require(not (base/"missing").exists(), "missing key")
        verify(exe, d, 7, OLD, budget)


def duel(exe, fault, budget, scenario, winner):
    # Both writers have fully formed a candidate before either can publish.
    with fixture(exe, 1, budget) as d:
        base = d.parent
        keys = {"same": (b"a", b"a"), "different": (b"a", b"z"), "unique": (b"y", b"y"),
                "delete": (b"a", b"a"), "guard": (b"a", b"z")}[scenario]
        actions = {"unique": ("add", "add"), "delete": ("delete", "replace")}.get(
            scenario, ("replace", "replace"))
        values = (b"first", b"second")
        if scenario == "guard":
            # At least one of these two records must remain present.
            actions = ("delete", "delete")
        commands = []
        for i, (op, key) in enumerate(zip(actions, keys)):
            snapshot = invoke(exe, d, ["view", "scan", f"../snapshot-{i}"])
            require((base/f"snapshot-{i}").read_bytes() == pack(sorted(OLD.items())), "decision input")
            cmd = ["commit", snapshot.stdout.decode().strip(), op, "../"+key.decode()]
            if op != "delete":
                (base/f"v{i}").write_bytes(values[i])
                cmd.append(f"../v{i}")
            commands.append(cmd)
        with paused(fault, d, commands[0], "prepared") as a, paused(fault, d, commands[1], "prepared") as b:
            require((d/"pending.2").exists() and (d/"pending.3").exists(), "both staged")
            view(exe, d, 1, OLD)
            processes = [a, b]
            loser = 1-winner
            gen = 2+winner
            finish(processes[winner], gen)
            before = image(d)
            finish(processes[loser], code=10)
            require(image(d) == before, "stale writer published")
        state = dict(OLD)
        if actions[winner] == "delete":
            del state[keys[winner]]
        else:
            state[keys[winner]] = values[winner]
        view(exe, d, gen, state)
        # Re-evaluate the original operation against the newly read data.
        if scenario == "different":
            success(exe, d, ["commit", str(gen), *commands[loser][2:]], 4)
            state[keys[loser]] = values[loser]
            gen = 4
        if scenario == "guard":
            require(len(state.keys() & set(keys)) == 1, "write skew")
        if scenario == "unique":
            invoke(exe, d, ["commit", str(gen), *commands[loser][2:]], 5)
        if scenario == "delete" and winner == 0:
            invoke(exe, d, ["commit", str(gen), *commands[loser][2:]], 4)
        verify(exe, d, gen, state, budget)


def publication(exe, fault):
    for point in ("locked", "checked", "renamed", "before-ack"):
        with fixture(exe, 1) as d:
            new = point in ("renamed", "before-ack")
            gen, rows = (4, NEW) if new else (1, OLD)
            with paused(fault, d, COMMIT, point) as active:
                view(exe, d, gen, rows)
                for op in ("apply", "commit"):
                    invoke(exe, d, [op, str(gen), "delete", "../z"], 9)
                invoke(exe, d, ["recover"], 9)
                finish(active, code=-signal.SIGKILL)
            verify(exe, d, gen, rows)
            after = int(invoke(exe, d, ["commit", str(gen), "delete", "../z"]).stdout)
            verify(exe, d, after, {k: v for k, v in rows.items() if k != b"z"})
    # While A is staging g2, a legacy writer may still publish g3.
    with fixture(exe, 1) as d:
        with paused(fault, d, COMMIT, "reserved") as a:
            success(exe, d, ["apply", "1", "delete", "../z"], 3)
            finish(a, code=10)
        verify(exe, d, 3, {k: v for k, v in OLD.items() if k != b"z"})
    # An optimistic candidate cannot pass the guarded comparison while the
    # winner holds the lock, even though its own reservation is complete.
    with fixture(exe, 1) as d:
        with paused(fault, d, COMMIT, "prepared") as a:
            with paused(fault, d, ["commit", "1", "delete", "../z"], "checked") as b:
                finish(a, code=9)
                finish(b, 5)
        verify(exe, d, 5, {k: v for k, v in OLD.items() if k != b"z"})
    # A corrupted current marker must not be replaced by an in-flight writer.
    with fixture(exe, 1) as d:
        with paused(fault, d, COMMIT, "prepared") as a:
            (d/"CURRENT").write_bytes(bytes(24))
            finish(a, code=2)
            invoke(exe, d, ["view", "scan", "../out"], 2)
            require((d/"CURRENT").read_bytes() == bytes(24), "replaced corrupt base")


def conditional(exe, fault, budget):
    with fixture(exe, 1, budget) as d:
        base = d.parent
        view(exe, d, 1, OLD)
        for key in ("a", "z"):
            (base/("old-"+key)).write_bytes(OLD[key.encode()])
        first = ["replace-if", "../a", "../old-a", "../small"]
        other = ["replace-if", "../z", "../old-z", "../large"]
        with paused(fault, d, first, "matched") as writer:
            view(exe, d, 1, OLD)
            invoke(exe, d, other, 9)
            finish(writer, 2)
        before = image(d)
        invoke(exe, d, first, 10)
        require(image(d) == before, "failed predicate changed data")
        # The independent row is still valid despite an intervening commit.
        success(exe, d, other, 3)
        expected = {**OLD, b"a": NEW[b"y"], b"z": NEW[b"a"]}
        verify(exe, d, 3, expected, budget)
        # Compare bytes, not generation: A -> B -> A intentionally matches.
        success(exe, d, ["replace-if", "../a", "../small", "../old-a"], 4)
        success(exe, d, first, 5)
        verify(exe, d, 5, expected, budget)
        # A concurrently staged whole-store update must not erase this write.
        with paused(fault, d, ["commit", "5", "delete", "../c"], "prepared") as stale:
            (base/"empty").write_bytes(b"")
            success(exe, d, ["replace-if", "../a", "../small", "../empty"], 7)
            finish(stale, code=10)
        success(exe, d, ["replace-if", "../a", "../empty", "../small"], 8)
        verify(exe, d, 8, expected, budget)
        invoke(exe, d, ["replace-if", "../y", "../empty", "../small"], 4)
        (base/"long").write_bytes(bytes(65537))
        invoke(exe, d, ["replace-if", "../a", "../long", "../small"], 2)
        invoke(exe, d, ["replace-if", "../a", "../small", "../long"], 2)
        verify(exe, d, 8, expected, budget)


def guard_control(exe, budget):
    # Deliberate counterexample: both actors check two flags, but one-key
    # predicates cannot preserve the invariant that at least one stays on.
    for mode in ("commit", "replace-if"):
        with fixture(exe, 1, budget) as d:
            base = d.parent
            (base/"off").write_bytes(b"off")
            changes = []
            for i, key in enumerate(("a", "z")):
                gen = invoke(exe, d, ["view", "get", "../a", f"../a{i}",
                                     "get", "../z", f"../z{i}"]).stdout.decode().strip()
                require(all((base/f"{k}{i}").read_bytes() == OLD[k.encode()] for k in ("a", "z")), "two on")
                if mode == "commit":
                    changes.append([mode, gen, "replace", "../"+key, "../off"])
                else:
                    changes.append([mode, "../"+key, f"../{key}{i}", "../off"])
            success(exe, d, changes[0], 2)
            state = {**OLD, b"a": b"off"}
            if mode == "commit":
                invoke(exe, d, changes[1], 10)
                view(exe, d, 2, state)
            else:
                success(exe, d, changes[1], 3)
                state[b"z"] = b"off"
                view(exe, d, 3, state)


def main():
    results = {}
    for profile in ("debug", "release"):
        exe = ROOT/"out"/profile/"kv-tx"
        fault = exe.with_name("kv-tx-fault")
        counts = {}
        for budget in BUDGETS:
            snapshots(exe, fault, budget)
            conditional(exe, fault, budget)
            guard_control(exe, budget)
            for scenario in ("same", "different", "unique", "delete", "guard"):
                for winner in (0, 1):
                    duel(exe, fault, budget, scenario, winner)
                    counts[scenario] = counts.get(scenario, 0)+1
        print(profile, "3 snapshot and conditional schedules, writer duels", counts, flush=True)
        publication(exe, fault)
        print(profile, "guarded publication, forced termination and corruption OK", flush=True)
        report = crashes(exe, fault, COMMIT, 1, 4)
        results[profile] = dict(duels=counts, publication=report, budgets=BUDGETS,
                                remaining_flags={"commit": 1, "replace-if": 0})
        print(profile, {k: v for k, v in report.items() if k != "events"}, flush=True)
    require(results["debug"] == results["release"], "trace differs across profiles")
    (ROOT/"out/concurrency.json").write_text(json.dumps(results, indent=2)+"\n")


if __name__ == "__main__":
    main()
