"""Link a standalone Naxus SQL application to the in-process engine."""
from pathlib import Path
import sys

from tools.build.embedded import build

if __name__ == "__main__":
    build(*map(Path, sys.argv[1:]), sql=True)
