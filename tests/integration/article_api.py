"""Private HTTP adapter for M29.7 fixtures. No network listener or user SQL."""
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler
import json
import socket
import struct
import subprocess as sp

from tests.integration.check_articles import request, row
from tests.server.check_server import READ, WRITE, edit

FAILED = (409, ["failed"])
UNKNOWN = (503, ["unknown"])


def success(v, rows):
    return 200, ["ok", list(v), rows]


def decode(data):
    items = []
    while data:
        i, public, score, rev, size = struct.unpack_from(">IBBIH", data)
        if len(data) < 12+size:
            raise ValueError("short article")
        items.append([i, public, score, rev, data[12:12+size].hex()])
        data = data[12+size:]
    return items


def native(nx, op, args, expected, reader):
    if op == "search":
        data = b"\5"+request(0, *args)[2:]
    else:
        item = row(*args[:4], bytes.fromhex(args[4])) if op != "delete" else row(args[0], 0, 0)
        data = edit({"insert": 6, "update": 7, "delete": 8}[op], expected, item)
    try:
        p = sp.run([nx.exe, "article-client"], cwd=nx.root, capture_output=True,
                   input=(READ if reader else WRITE)+data, timeout=20)
    except sp.TimeoutExpired:
        return FAILED if op == "search" else UNKNOWN
    if p.returncode == 1:
        return FAILED
    if p.returncode or len(p.stdout) < 16:
        return FAILED if op == "search" else UNKNOWN
    return success(struct.unpack_from(">QQ", p.stdout), decode(p.stdout[16:]))


def postgres(db, op, args, expected, reader):
    role = "SET ROLE reader;" if reader else ""
    if op == "search":
        low, high, state, minimum = args
        result = db.sql(role+f"""
          SELECT json_build_array(token,seq,(
            SELECT coalesce(json_agg(json_build_array(id,published,score,revision,
              encode(body,'hex')) ORDER BY score DESC,id),'[]')
            FROM articles WHERE id BETWEEN {low} AND {high}
            AND ({state}=2 OR published={state}) AND score>={minimum}))
          FROM generation""")
        token, seq, items = json.loads(result)
        return success((token, seq), items)

    token, seq = expected
    i = args[0]
    change = f"DELETE FROM articles WHERE id={i}"
    if op != "delete":
        _, public, score, rev, body = args
        values = f"{public},{score},{rev},decode('{bytes.fromhex(body).hex()}','hex')"
        if op == "insert":
            change = f"INSERT INTO articles VALUES ({i},{values})"
        else:
            change = f"UPDATE articles SET (published,score,revision,body)=({values}) WHERE id={i}"
    # One transaction. Lock the generation before touching an article.
    sql = role+f"""
          DO $$ BEGIN
            PERFORM 1 FROM generation WHERE token={token} AND seq={seq} FOR UPDATE;
            IF NOT FOUND THEN RAISE EXCEPTION 'stale'; END IF;
            {change};
            IF NOT FOUND THEN RAISE EXCEPTION 'missing'; END IF;
            UPDATE generation SET seq=seq+1;
          END $$;
          SELECT token,seq FROM generation"""
    try:
        p = sp.run([db.bin/"psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose",
                    "-h", db.root, "-p", "55439", "-d", "postgres", "-U", "nxbench", "-c", sql],
                   env=db.env, capture_output=True, text=True, timeout=20)
    except sp.TimeoutExpired:
        return UNKNOWN
    if p.returncode:
        if p.returncode != 1:
            return UNKNOWN
        if not any(code+":" in p.stderr for code in ("23505", "23514", "42501", "P0001")):
            raise ValueError(p.stderr)
        return FAILED
    result = p.stdout.strip()
    return success(map(int, result.split("|")), [])


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        op = self.path.removeprefix("/articles/")
        args, expected, reader = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if op == "get":
            op, args = "search", [args[0], args[0], 2, 0]
        numbers = args[:-1] if op in ("insert", "update") else args
        if not all(type(n) is int for n in numbers + (expected or [])):
            raise ValueError("expected integer fields")
        status, payload = self.server(op, args, expected, reader)
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def api(backend, op, args, expected=None, reader=True):
    # Only this pair can reach the fixture. No shared port or credentials on HTTP.
    client, peer = socket.socketpair()
    with client, peer, ThreadPoolExecutor(1) as pool:
        client.settimeout(25)
        peer.settimeout(25)
        def serve():
            with peer:
                Handler(peer, ("local", 0), backend)

        task = pool.submit(serve)
        http = HTTPConnection("localhost")
        http.sock = client
        http.request("POST", "/articles/"+op, json.dumps([args, expected, reader]))
        try:
            with http.getresponse() as response:
                payload = json.load(response)
        finally:
            task.result()
        return response.status, payload
