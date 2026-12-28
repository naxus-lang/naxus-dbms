"""Check the actual C scanner against Statement.execute, including its failed-tx guard."""
from pathlib import Path
import re
import subprocess as sp
from tempfile import TemporaryDirectory

from tools.build.sql import ROOT

SQL = ROOT/'src/sql'
# In Statement.execute order. Repeated checks matter: ROLLBACK is both the
# failed-state exception and the upper end of the transaction range.
GUARDS = '''
!=ROLLBACK_K ==SELECT_K ==EXPLAIN_K !=SELECT_K ==INDEXES_K ==ALTER_K ==DROP_K
>=BEGIN_K >ROLLBACK_K ==BEGIN_K ==COMMIT_K ==UPDATE_K ==DELETE_K ==CREATE_K
==INSERT_K ==LIST_K ==DESCRIBE_K ==SELECT_K
'''.split()


def check(scanner, main):
    body = main.split('execute(): int {', 1)[1]
    guards = re.findall(r'\b(?:kind|sql_token\(\))\s*([!<>=]+)\s*(?:u64\()?([0-9]+)', body)
    checks = []
    for expected, (op, number) in zip(GUARDS, guards, strict=True):
        name = expected.lstrip('!<>=')
        assert expected==op+name, (expected, op)
        checks.append(f'_Static_assert({name} == {number}, "{name} != {number} in Statement.execute");')
    # Older versions distinguish unsupported statements from ordinary names.
    groups = [(1, 'select as from'), (2, 'create table insert into values integer primary key not null where'),
              (3, 'update delete begin commit rollback'), (4, 'alter drop'), (5, 'explain')]
    for version, words in groups:
        for word in words.split():
            fallback = 'IDENT' if version==2 and word not in ('create', 'insert') else 'OTHER_SQL'
            checks.append(f'keyword("{word}", {version}, {word.upper()}_K, {fallback});')
    source = '''
#include <ctype.h>
#include <stdint.h>
#include <string.h>
#include <strings.h>
''' + scanner + '''
#include <assert.h>
static void keyword(const char *name,int since,int kind,int old) {
    char text[32]="/*x*/ ";
    size_t start=strlen(text), n=strlen(name);
    strcpy(text+start,name);
    for (size_t i=0;i<n;i+=2) text[start+i]=(char)toupper((unsigned char)name[i]);
    for (protocol=1;protocol<=6;++protocol) {
        struct scanner token={.s=text};
        text[start+n]=',';
        assert(lex(&token)==(protocol>=since ? kind : old));
        assert(token.start==start && token.at==start+n && lex(&token)==',');
        text[start+n]='_';
        token.at=0;
        assert(lex(&token)==IDENT && token.at==start+n+1);
    }
}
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
    main = (SQL/'statement.nx').read_text()
    check(scanner, main)
    try:
        check(scanner.replace('ROLLBACK_K', 'EXTRA_K, ROLLBACK_K', 1), main)
    except AssertionError as error:
        assert 'ROLLBACK_K !=' in str(error), error
    else:
        raise AssertionError('undetected token insertion before ROLLBACK')
    print('C scanner, Statement.execute guards and injected ROLLBACK drift OK')
