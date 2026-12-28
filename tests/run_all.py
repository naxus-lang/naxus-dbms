"""Serial functional test plan shared with the focused mise tasks."""
import argparse
import fcntl
from hashlib import sha256
import os
from pathlib import Path
import subprocess as sp
import sys
from tempfile import mkdtemp

from tests.integration.ubuntu import GUEST_TESTS
from tools.build.sql import ROOT

SDK = Path(".work/sdk")
SERVERS = ("out/debug/naxus-dbms", "out/release/naxus-dbms")
PY = (sys.executable, "-B", "-u", "-m")
GROUPS = {
    "benchmark": [
        ("unit.check_server_sql_benchmark",),
        ("unit.check_milestone",),
    ],
    "articles": [
        ("unit.check_layout",),
        ("integration.check_articles",),
        ("concurrency.check_transactions",),
        ("regression.check_article_index",),
        ("server.check_server",),
        ("recovery.check_article_background",),
        ("regression.check_article_demand",),
    ],
    "sql": [
        ("unit.check_sql_tokens",),
        ("unit.check_sql_workspace", SDK),
        ("server.check_sql_access",),
        ("server.check_sql_compat",),
        ("recovery.check_sql_interrupt", SDK),
        ("recovery.check_sql_preview_interrupt", SDK),
        ("concurrency.check_sql_branch", SDK),
        ("server.check_sql_preview", SDK),
        ("server.check_sql_compare", SDK),
        ("server.check_sql_preview_limits", SDK),
        ("server.check_sql",),
        ("server.check_sql_tables",),
        ("server.check_sql_transactions",),
        ("server.check_sql_alter",),
        ("server.check_sql_indexes",),
        ("server.check_sql_schema",),
        ("server.check_sql_queries",),
        ("server.check_sql_plans", SDK),
        ("server.check_sql_views", SDK),
        ("server.check_sql_query_sessions",),
        ("server.check_sql_query_limits",),
        ("server.check_sql_standalone", SDK),
        ("recovery.check_sql_wal", SDK),
    ],
    "embedded": [
        ("embedded.check_persistent", SDK),
        ("embedded.check_transactions", SDK),
        ("embedded.check_modes", SDK),
        ("embedded.check_recovery", SDK),
        ("embedded.check_checkpoint", SDK),
        ("embedded.check_resident", SDK),
        ("embedded.check_values", SDK),
        ("embedded.check_preview", SDK),
        ("embedded.check_mask", SDK),
    ],
    "embedded-sql": [
        ("embedded_sql.check_memory", SDK, *SERVERS),
        ("embedded_sql.check_storage", SDK, *SERVERS),
        ("embedded_sql.check_preview", SDK, *SERVERS),
    ],
}
OTHER = [
    ("regression.check_article_commit",),
    ("regression.check_article_head",),
    ("regression.check_article_read",),
    ("integration.check_article_api",),
    ("recovery.check_article_wal",),
    ("recovery.check_tree_wal", SDK),
    ("recovery.check_sql_catalog",),
    ("concurrency.check_sql_tree", SDK),
    ("concurrency.check_publication", SDK),
    ("integration.check_bulk",),
    ("integration.check_edits",),
    ("integration.check_managed",),
    ("recovery.check_compact",),
    ("regression.check_reuse",),
    ("regression.check_ingest",),
    ("regression.check_reserve",),
    ("regression.check_update",),
    ("regression.check_update_state",),
    ("regression.check_slices",),
]
VERSIONS = ("6bf834a", "dac8c24", "e442e96", "3f74f00")
PUBLISHED = "738c834"
# These two intermediate implementations were never separate commits.
PREVIEWS = {
    "step2": "3aeffa27c688d10867fd19751fffadb0bb54e5cd2bf282db0e3fe86090a98843",
    "step3": "6ebf0c65b87f795e250ad38ac6df6d59c1464bf78be059004b7e529cbf5d604c",
}
PERFORMANCE = {"regression.check_ingest_tail", "regression.check_performance", "research.check_query"}


def historical(work):
    v2, v3, v4, v5 = (work/rev/SERVERS[1] for rev in VERSIONS)
    p2, p3 = (work/step/"naxus-dbms" for step in PREVIEWS)
    ref = work/PUBLISHED
    return [
        ("server.check_sql_migrate", v3, SDK),
        ("server.check_sql_compat", v2, v3, v4, v5, p2, p3),
        ("server.check_sql_query_sessions", v4),
        ("server.check_sql_standalone", SDK, v2),
        ("server.check_sql_preview_limits", SDK, p3),
        ("server.check_sql_compare", SDK, p2),
        ("server.check_sql_preview", SDK, v5, v3),
        ("concurrency.check_sql_branch", SDK, v5),
        ("embedded_sql.check_memory", SDK, ref/SERVERS[0], ref/SERVERS[1]),
        ("embedded_sql.check_storage", SDK, "--reference", ref),
        ("embedded_sql.check_preview", SDK, ref/SERVERS[0], ref/SERVERS[1]),
        ("server.check_sql_preview_series", ref/SERVERS[1], SERVERS[1]),
    ]


def coverage():
    planned = set()
    for _, cmd in commands(Path(".")):
        module = cmd[len(PY)]
        if module == "tests.integration.ubuntu":
            planned.update(GUEST_TESTS)
        elif module.startswith("tests."):
            planned.add(module.removeprefix("tests."))
    found = {".".join(p.relative_to(ROOT/"tests").with_suffix("").parts)
             for p in (ROOT/"tests").rglob("check_*.py")}
    if planned != found - PERFORMANCE:
        raise ValueError(f"update regression plan: missing={found-PERFORMANCE-planned}, "
                         f"unexpected={planned-(found-PERFORMANCE)}")
    return len(planned)


def prepare(work):
    for name, expected in PREVIEWS.items():
        path = Path(".work")/name/"naxus-dbms"
        data = path.read_bytes()
        if sha256(data).hexdigest() != expected:
            raise ValueError(f"unexpected SQL preview binary: {path}")
        target = work/name/path.name
        target.parent.mkdir()
        target.write_bytes(data)
        target.chmod(0o700)
    for rev in (*VERSIONS, PUBLISHED):
        dest = work/rev
        dest.mkdir()
        archive = sp.check_output(["git", "archive", rev, "src", "tools/build", "tools/__init__.py"])
        sp.run(["tar", "-xf", "-"], cwd=dest, input=archive, check=True)
        sp.run([*PY, "tools.build.sql", SDK.resolve()], cwd=dest, check=True)
        if rev == PUBLISHED:
            sp.run([sys.executable, "-B", "-c",
                    "from pathlib import Path; from tools.build.sql import build; import sys; "
                    "build(Path(sys.argv[1]),Path('faults'),faults=True)", SDK.resolve()],
                   cwd=dest, check=True)


def commands(work, group=None):
    if group is None:
        yield ROOT, (*PY, "tools.build.build", SDK)
        yield ROOT, (*PY, "tools.build.sql", SDK)
    for name in ([group] if group else GROUPS):
        for mod, *args in GROUPS[name]:
            yield ROOT, (*PY, "tests."+mod, *args)
        if name == "benchmark":
            yield ROOT/"benchmarks", (*PY, "unittest", "discover", "-s", "tests")
    if group is not None:
        return
    for probe, action in (("ingest", "baseline"), ("update", "controls"), ("reserve", "baseline")):
        yield ROOT, (*PY, f"research.storage.{probe}_probe", action)
    for mod, *args in OTHER + historical(work):
        yield ROOT, (*PY, "tests."+mod, *args)
    yield ROOT, (*PY, "tests.integration.ubuntu")


def execute(work, jobs):
    failed = []
    jobs = list(jobs)
    if not jobs:
        raise ValueError("empty test plan")
    env = dict(os.environ, NX_DBMS_TEST_OUT=str(work), PYTHONUNBUFFERED="1")
    env.pop("PYTHONOPTIMIZE", None)
    for index, (cwd, command) in enumerate(jobs, 1):
        module = command[len(PY)]
        log = work/f"{index:02d}-{module}.log"
        print(f"[{index}/{len(jobs)}]", *command[len(PY):], flush=True)
        with log.open("xb") as out:
            result = sp.run(command, cwd=cwd, env=env, stdout=out, stderr=sp.STDOUT)
        if result.returncode:
            print(f"FAIL ({result.returncode}) {log}", flush=True)
            print("\n".join(log.read_text(errors="replace").splitlines()[-15:]))
            failed.append(log.name)
            if module in ("tools.build.build", "tools.build.sql"):
                break  # Never test stale executables after a build failure.
        else:
            print(f"PASS {module}", flush=True)
    print(f"{len(jobs)} planned, {index-len(failed)} passed, {len(failed)} failed, "
          f"{len(jobs)-index} not run", *failed, flush=True)
    return int(bool(failed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", nargs="?", choices=GROUPS)
    args = parser.parse_args()
    os.chdir(ROOT)
    if not __debug__:
        parser.error("enable assertions")
    # Share the milestone benchmark's lock across worktrees.
    common = sp.check_output(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
                             text=True).strip()
    fd = os.open(common, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        work = Path(mkdtemp(prefix="regression-", dir=ROOT/".work"))
        print("Logs:", work, flush=True)
        if not args.group:
            print(coverage(), "functional modules, plus benchmark unit tests")
            prepare(work)
        return execute(work, commands(work, args.group))
    finally:
        os.close(fd)


if __name__ == "__main__":
    sys.exit(main())
