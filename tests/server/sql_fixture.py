"""Private SQL server and protocol helpers. PostgreSQL is not needed to run them."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import socket
import subprocess as sp
import time

from tests.server.check_sql import receive, send

READ, WRITE, ADMIN = (os.urandom(32) for _ in range(3))


def wait_for(probe):
    for _ in range(500):
        result = probe()
        if result:
            return result
        time.sleep(.01)
    raise AssertionError("timeout waiting for SQL worker")


def published(db, generation):
    # Observe physical identity only once the matching NXH3 is installed
    # and both segments have been retired. Never resend a transaction.
    data=db.path/'data'
    def done():
        head=(data/'tree.nxb').read_bytes()
        return (head[:4]==b'NXH3' and int.from_bytes(head[84:92],'big')==int(generation['seq'])
                and not any(f.stat().st_size for f in (data/'wal.d').iterdir()))
    wait_for(done)


def run(args, input=b'', code=0, **kwargs):
    p = sp.run(args, input=input, capture_output=True, timeout=15, **kwargs)
    assert p.returncode == code, (args, p.returncode, p.stdout[-500:], p.stderr[-300:])
    for key in (READ, WRITE, ADMIN):
        assert key not in p.stdout+p.stderr
    return p


class Database:
    def __init__(self, exe, path):
        self.exe = exe
        self.path = Path(path)
        self.args = [exe, '-d', path]
        self.endpoint = self.path/'sql.sock'

    def init(self, **kwargs):
        return run([*self.args, 'init'], **kwargs)

    @contextmanager
    def serve(self, **env):
        args = [*self.args, 'serve', '--write-key-fd', '0', '--admin-key-fd', '0']
        with sp.Popen(args, stdin=sp.PIPE, stderr=sp.PIPE, env={**os.environ, **env}) as p:
            try:
                p.stdin.write(READ+WRITE+ADMIN)
                p.stdin.close()

                def ready():
                    if p.poll() is not None:
                        raise AssertionError(('serve', p.returncode, p.stderr.read()))
                    with socket.socket(socket.AF_UNIX) as s:
                        return not s.connect_ex(str(self.endpoint))

                wait_for(ready)
                yield p
            finally:
                p.terminate()
                p.wait(timeout=5)
                # A stopped listener can have a final session/engine finishing
                # its WAL decision. Wait for the inherited ownership to end.
                fd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    def released():
                        try:
                            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            return True
                        except BlockingIOError:
                            return False
                    wait_for(released)
                finally:
                    os.close(fd)

    @contextmanager
    def api(self, key=READ):
        with socket.socket(socket.AF_UNIX) as s:
            s.settimeout(10)
            s.connect(str(self.endpoint))
            s.sendall(key)
            with s.makefile('rwb') as f:
                hello = receive(f)
                assert hello['ok'] and hello["maxVersion"] == 5
                yield f

    def cli(self, sql, key=READ, code=0, version=5):
        p = run([*self.args, '--json', '-c', sql], key, code)
        assert not p.stderr, p.stderr
        result = json.loads(p.stdout)
        assert result['ok'] == (code == 0) and result['id'] == '1' and result['v'] == version
        if code:
            assert result['error']['retryable'] is False and 'rows' not in result
        return result

    def state(self):
        info = self.cli(r'\dt')
        state = [info]
        for _, name in info['rows']:
            state.extend([self.cli(r'\d '+name), self.cli('SELECT * FROM '+name)])
        for result in state:
            result['rows'].sort(key=repr)
        return state


def request(sql, version=2):
    return dict(v=version, id='1', op='execute', sql=sql)


def execute(f, sql):
    return send(f, request(sql,3))
