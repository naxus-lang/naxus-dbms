"""Exercise Linux WAL crash and allocation paths against the normal binary."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from tools.build.build import ROOT
from tests.regression.check_reserve import verify as allocation
from tests.recovery.check_tree_wal import verify as recovery


if __name__=="__main__":
    os.environ["NX_WAL_RESERVE_MIB"] = "8"
    for profile in ("debug","release"):
        exe = ROOT/"out/faults"/profile/"kv-bulk"
        normal = ROOT/"out"/profile/"kv-bulk"
        for mode in range(4):
            with TemporaryDirectory() as folder:
                recovery(exe,Path(folder),mode)
        for fail,kill in ((False,None),(True,None),(False,"wal-half"),
                          (False,"wal-sync"),(False,"wal-reserved")):
            with TemporaryDirectory() as folder:
                allocation(exe,normal,folder,fail,kill)
        print(profile,"46 WAL kills, replay, allocation, fallback, three delete kills OK")
