"""Check the actual C scanner against App.execute, including its failed-tx guard."""
from pathlib import Path
import re
import subprocess as sp
from tempfile import TemporaryDirectory

from tools.build.sql import ROOT

SQL = ROOT/'src/sql'
# In App.execute order. Repeated checks matter: ROLLBACK is both the
# failed-state exception and the upper end of the transaction range.
GUARDS = '''
!=ROLLBACK_K ==SELECT_K ==EXPLAIN_K !=SELECT_K ==INDEXES_K ==ALTER_K ==DROP_K
>=BEGIN_K >ROLLBACK_K ==BEGIN_K ==COMMIT_K ==UPDATE_K ==DELETE_K ==CREATE_K
==INSERT_K ==LIST_K ==DESCRIBE_K ==SELECT_K
'''.split()


def check(scanner, main):
    body = main.split('execute(): int {', 1)[1].split('run(): double', 1)[0]
    guards = re.findall(r'\b(?:kind|sql_token\(\))\s*([!<>=]+)\s*(?:u64\()?([0-9]+)', body)
    checks = []
    for expected, (op, number) in zip(GUARDS, guards, strict=True):
        name = expected.lstrip('!<>=')
        assert expected==op+name, (expected, op)
        checks.append(f'_Static_assert({name} == {number}, "{name} != {number} in App.execute");')
    # lex() also relies on contiguous CREATE_K+i and UPDATE_K+i ranges.
    for word in 'select create insert update delete begin commit rollback alter drop explain'.split():
        checks.append(f'if (lex(&(struct scanner){{.s="{word}"}}) != {word.upper()}_K) return 1;')
    source = '''
#include <ctype.h>
#include <stdint.h>
#include <string.h>
#include <strings.h>
''' + scanner + '''
int main(void) {
    protocol=5;
''' + '\n'.join(checks) + '\n}\n'
    with TemporaryDirectory() as tmp:
        exe = Path(tmp)/'tokens'
        p = sp.run(['cc', '-std=c11', '-x', 'c', '-', '-o', exe], input=source,
                   text=True, capture_output=True, timeout=15)
        if p.returncode:
            raise AssertionError(p.stderr)
        sp.run([exe], check=True, timeout=5)


if __name__ == '__main__':
    scanner = (SQL/'scanner.h').read_text()
    main = (SQL/'main.nx').read_text()
    check(scanner, main)
    try:
        check(scanner.replace('ROLLBACK_K', 'EXTRA_K, ROLLBACK_K', 1), main)
    except AssertionError as error:
        assert 'ROLLBACK_K !=' in str(error), error
    else:
        raise AssertionError('undetected token insertion before ROLLBACK')
    print('C scanner, App.execute guards and injected ROLLBACK drift OK')
