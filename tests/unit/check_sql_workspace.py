"""Verify SQL workspace lifetime and buffered range decoding on the real session translation unit."""
import os
from pathlib import Path
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tools.build.sql import ROOT


def check(sdk,source):
    json=Path(os.environ.get("JSON_C_PREFIX","/opt/homebrew/opt/json-c"))
    with TemporaryDirectory() as tmp:
        exe=Path(tmp)/"workspace"
        sp.run(["cc","-std=c11","-D_DARWIN_C_SOURCE","-DNX_SQL","-Wall","-Wextra","-Werror",
                "-O2","-Wl,-dead_strip","-iquote",ROOT,"-I",sdk/"runtime","-I",json/"include",
                Path(__file__).with_name(source),json/"lib/libjson-c.a","-o",exe],check=True)
        sp.run([exe],check=True,timeout=10)
    print(source,"OK")


if __name__=="__main__":
    for source in ("sql_workspace.c","sql_range.c","sql_disconnect.c","sql_commit.c","sql_receipt.c",
                   "sql_preview_read.c","sql_view_pipe.c","sql_deadline.c"):
        check(Path(sys.argv[1]),source)
    with TemporaryDirectory() as tmp:
        exe=Path(tmp)/"value_crc"
        for flags in ([],["-U__ARM_FEATURE_CRC32"]):
            sp.run(["cc","-std=c11","-O2","-Wall","-Wextra","-Werror",*flags,"-iquote",ROOT,
                    Path(__file__).with_name("value_crc.c"),"-lz","-o",exe],check=True)
            sp.run([exe],check=True,timeout=10)
        print("value_crc.c native and portable OK")
        for source in ("storage_word.c","sql_commit_input.c","sql_slot.c","sql_leaf.c"):
            sp.run(["cc","-std=c11","-O2","-Wall","-Wextra","-Werror","-DNX_SQL","-D_DARWIN_C_SOURCE",
                    "-Wl,-dead_strip","-iquote",ROOT,Path(__file__).with_name(source),
                    "-lz","-o",exe],check=True)
            sp.run([exe],check=True,timeout=10,cwd=tmp)
            print(source,"OK")
