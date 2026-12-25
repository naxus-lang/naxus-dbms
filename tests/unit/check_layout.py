"""Check product boundaries and load the DBMS test/measurement entry points."""
import importlib
from pathlib import Path
import re
import unittest

from tools.build.build import ROOT


class Layout(unittest.TestCase):
    def test_product(self):
        self.assertFalse((ROOT/"bulk").exists())
        for base in ("engine", "server", "client", "protocol", "platform", "cli"):
            self.assertTrue((ROOT/"src"/base).is_dir(), base)
        for path in (ROOT/"src").rglob("*"):
            if not path.is_file():
                continue
            with self.subTest(path=path):
                self.assertNotIn(path.suffix, {".py", ".pyc"})
                if path.suffix in {".h", ".c", ".nx"}:
                    text = path.read_text()
                    self.assertNotRegex(text, r"""(?:#include "|from ')[^"'\n]*(research|tests|tools|benchmarks)/""")
                    for name in re.findall(r"from '([.][^']+)'", text):
                        self.assertTrue((path.parent/name).is_file(), name)

    def test_modules(self):
        # Drivers for other DBMSs and the original probe projects have their
        # own dependencies. Check the integrated DBMS commands without running them.
        for folder in ("tools", "tests", "research/cache", "research/experiments",
                       "research/wal", "research/storage"):
            for p in (ROOT/folder).rglob("*.py"):
                if p.name != "__init__.py" and p.resolve() != Path(__file__).resolve():
                    with self.subTest(path=p):
                        importlib.import_module(".".join(p.relative_to(ROOT).with_suffix("").parts))
        for module in set(re.findall(r"-m (benchmarks\.workloads\.\w+)", (ROOT/"README.md").read_text())):
            importlib.import_module(module)


if __name__ == "__main__":
    unittest.main()
