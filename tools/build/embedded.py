"""Build a standalone consumer of the embedded Naxus sources and C adapter."""
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]


def guards(work):
    # Derive the C recovery boundaries from the same integer FFI declarations
    # as the engine. A failure short-circuits subsequent calls until finish.
    sources = [work/"platform/common/io-ffi.nx", *sorted((work/"engine").rglob("*.nx"))]
    rename, wrappers = [], []
    for source in sources:
        for name, params, result in re.findall(
                r'extern "C" function (bk_\w+)\((.*?)\): (\w+);', source.read_text()):
            if name in {"bk_article_enable", "bk_article_active", "bk_article_timer",
                        "bk_article_plan", "bk_article_save", "bk_article_flush", "bk_article_done"}:
                continue
            args = [] if not params else params.split(",")
            assert all(p.endswith(": u64") for p in args)
            names = [f"a{i}" for i in range(len(args))]
            signature = ", ".join("U "+a for a in names) or "void"
            c = {"u64": "U", "CInt": "int", "void": "void"}[result]
            fallback = "return;" if c == "void" else "return 0;"
            prefix = "" if c == "void" else "return "
            rename.append(f"#define {name} raw_{name}")
            wrappers.append(f"""#undef {name}
{c} {name}({signature}) {{
    if (call.error) {fallback}
    if (sigsetjmp(call.guard, 0)) {fallback}
    {prefix}raw_{name}({', '.join(names)});
}}""")
    (work/"rename.h").write_text("\n".join(rename)+"\n")
    (work/"guards.h").write_text("\n".join(wrappers)+"\n")


def build(sdk, app, output, faults=False, stops=False, sql=False):
    sdk, app, output = sdk.resolve(), app.resolve(), output.resolve()
    with TemporaryDirectory(dir=output.parent) as stage:
        work = Path(stage)/"src"
        shutil.copytree(ROOT/"src/engine", work/"engine",
                        ignore=shutil.ignore_patterns("row-policy.nx"))
        shutil.copytree(ROOT/"src/platform", work/"platform")
        shutil.copyfile(work/"engine/adapter/plain.nx", work/"engine/adapter/row-policy.nx")
        shutil.copytree(ROOT/"src/embedded", work/"embedded")
        if sql:
            shutil.copytree(ROOT/"src/sql", work/"sql")
            shutil.copytree(ROOT/"src/embedded-sql", work/"embedded-sql")
            shutil.copyfile(work/"sql/storage/embedded-store.nx", work/"sql/storage/store.nx")
        shutil.copytree(app, work/"src")
        guards(work)
        name = "sql-app" if sql else "kv-app"
        (work/"naxus.toml").write_text(
            f'name = "{name}"\nversion = "0.1.0"\ntype = "application"\ntarget = "native"\n')
        nx = sdk/"bin/naxus"
        flags = ["cc", "-std=c11", "-D_DARWIN_C_SOURCE", "-O2", "-Wall", "-Wextra",
                 "-Werror", "-Wno-unused-function", "-Wno-unused-variable",
                 "-I", sdk/"runtime", "-iquote", work.parent, "-iquote", work]
        if stops:
            flags.append("-DNX_EMBEDDED_STOP")
        if faults:
            flags.append("-DNX_EMBEDDED_TEST")
        objects = ["engine.o"]
        extra = []
        if sql:
            json = Path(os.environ.get("JSON_C_PREFIX", "/opt/homebrew/opt/json-c"))
            flags += ["-I", json/"include"]
            sp.run([nx, "compile", "embedded-sql/host/main.nx", "--entry", "host",
                    "--di-stack", "-o", "tree.ll"], cwd=work, check=True)
            sp.run(["cc", "-Wno-override-module", "-O2", "-c", "tree.ll", "-o", "tree.o"], cwd=work, check=True)
            sp.run(flags+["-c", "embedded-sql/session.c", "-o", "session.o"], cwd=work, check=True)
            objects += ["tree.o", "session.o"]
            extra = ["--link", json/"lib/libjson-c.a"]
        engine = "embedded-sql/tree.c" if sql else "embedded/engine.c"
        sp.run(flags+["-c", engine, "-o", "engine.o"], cwd=work, check=True)
        # A new engine FFI entry must have a recovery wrapper. Reject
        # unexpected host effects even if the linker would discard them.
        symbols = set(sp.check_output(["nm", *objects], cwd=work, text=True).split())
        # The recovery point stays in each C frame. Its zero savemask
        # requires that the adapter leave signal handling to the host.
        forbidden = {"_sigaction", "_sigprocmask", "_pthread_sigmask", "_sigsetmask",
                     "_sigblock", "_sigsuspend", "_sigaltstack", "_sigwait",
                     "_fork", "_socket", "_socketpair", "_chdir", "_fchdir", "_signal",
                     "_dup2", "_atexit", "_exit", "__exit", "_pthread_create"}
        missing = {s for s in symbols if s.startswith("_bk_") and "_raw"+s not in symbols}
        if missing or forbidden & symbols:
            raise ValueError((missing, forbidden & symbols))
        library = "libnaxus-sql.a" if sql else "libnaxus-kv.a"
        sp.run(["ar", "rcs", library, *objects], cwd=work, check=True)
        sp.run([nx, "check"], cwd=work, check=True)
        system = Path(sp.check_output(["xcrun", "--show-sdk-path"], text=True).strip())
        links = ["--link", work/library, "--link", system/"usr/lib/libz.tbd", *extra]
        if (app/"host.c").exists():
            sp.run(flags+["-c", "src/host.c", "-o", "host.o"], cwd=work, check=True)
            links += ["--link", work/"host.o"]
        sp.run([nx, "build", "--release", *links], cwd=work, check=True)
        shutil.copy2(work/"out/release"/name, output)


if __name__ == "__main__":
    build(*map(Path, sys.argv[1:]))
