"""Realtime Todo — a full-stack clone built on the Python standard library only.

REST API for CRUD, a hand-rolled RFC 6455 WebSocket server for live updates,
and a zero-build frontend in static/. State lives in a JSON file guarded by a
lock; every mutation is broadcast to all connected browsers.

Run:  python server.py            (port 8000, or $PORT)
Test: python -m unittest discover -s tests -v
"""

import base64
import hashlib
import json
import os
import struct
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

ROOT = Path(__file__).resolve().parent
STATIC_DIR = ROOT / "static"
DATA_FILE = ROOT / "data.json"
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


# ---------------------------------------------------------------------- store

class TodoStore:
    """Thread-safe todo collection persisted to a JSON file."""

    def __init__(self, path: Path):
        self.path = path
        self.lock = threading.Lock()
        self.todos: dict[str, dict] = {}
        self._load()

    def _load(self):
        if self.path.exists():
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
                for todo in raw.get("todos", []):
                    self.todos[todo["id"]] = todo
            except (ValueError, KeyError, TypeError):
                self.todos = {}

    def _save_locked(self):
        ordered = sorted(self.todos.values(), key=lambda t: t["created_at"])
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps({"todos": ordered}, indent=2), encoding="utf-8")
        tmp.replace(self.path)

    def list(self, filter_name: str = "all") -> list[dict]:
        with self.lock:
            ordered = sorted(self.todos.values(), key=lambda t: t["created_at"])
            if filter_name == "active":
                ordered = [t for t in ordered if not t["done"]]
            elif filter_name == "done":
                ordered = [t for t in ordered if t["done"]]
            return [dict(t) for t in ordered]

    def create(self, title: str) -> dict:
        now = time.time()
        todo = {
            "id": uuid.uuid4().hex,
            "title": title,
            "done": False,
            "created_at": now,
            "updated_at": now,
        }
        with self.lock:
            self.todos[todo["id"]] = todo
            self._save_locked()
        return dict(todo)

    def update(self, todo_id: str, title=None, done=None):
        with self.lock:
            todo = self.todos.get(todo_id)
            if todo is None:
                return None
            if title is not None:
                todo["title"] = title
            if done is not None:
                todo["done"] = bool(done)
            todo["updated_at"] = time.time()
            self._save_locked()
            return dict(todo)

    def delete(self, todo_id: str) -> bool:
        with self.lock:
            if todo_id not in self.todos:
                return False
            del self.todos[todo_id]
            self._save_locked()
            return True

    def clear_done(self) -> int:
        with self.lock:
            done_ids = [tid for tid, t in self.todos.items() if t["done"]]
            for tid in done_ids:
                del self.todos[tid]
            if done_ids:
                self._save_locked()
            return len(done_ids)


STORE = TodoStore(DATA_FILE)

# ------------------------------------------------------------------ websocket

CLIENTS: set = set()
CLIENTS_LOCK = threading.Lock()


def ws_accept_key(client_key: str) -> str:
    digest = hashlib.sha1((client_key + WS_GUID).encode()).digest()
    return base64.b64encode(digest).decode()


def ws_frame(payload: bytes, opcode: int = 1) -> bytes:
    """Server->client frame: FIN set, no mask."""
    header = bytearray([0x80 | opcode])
    length = len(payload)
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header += struct.pack(">H", length)
    else:
        header.append(127)
        header += struct.pack(">Q", length)
    return bytes(header) + payload


def ws_read_frame(rfile) -> tuple[int, bytes] | None:
    """Read one client frame. Returns (opcode, payload) or None on EOF."""
    head = rfile.read(2)
    if len(head) < 2:
        return None
    opcode = head[0] & 0x0F
    masked = head[1] & 0x80
    length = head[1] & 0x7F
    if length == 126:
        length = struct.unpack(">H", rfile.read(2))[0]
    elif length == 127:
        length = struct.unpack(">Q", rfile.read(8))[0]
    mask = rfile.read(4) if masked else b"\x00" * 4
    payload = bytearray(rfile.read(length))
    if masked:
        for i in range(len(payload)):
            payload[i] ^= mask[i % 4]
    return opcode, bytes(payload)


def broadcast(message: dict):
    data = ws_frame(json.dumps(message).encode())
    dead = []
    with CLIENTS_LOCK:
        targets = list(CLIENTS)
    for conn in targets:
        try:
            conn.sendall(data)
        except OSError:
            dead.append(conn)
    if dead:
        with CLIENTS_LOCK:
            for conn in dead:
                CLIENTS.discard(conn)


def presence_count() -> int:
    with CLIENTS_LOCK:
        return len(CLIENTS)


# ---------------------------------------------------------------------- http

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "RealtimeTodo/1.0"

    # -- helpers ---------------------------------------------------------
    def log_message(self, fmt, *args):  # keep test output clean
        pass

    def _send_json(self, status: int, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path, content_type: str):
        if not path.exists():
            self._send_json(404, {"error": "not found"})
            return
        body = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            value = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None
        return value if isinstance(value, dict) else None

    @staticmethod
    def _clean_title(value) -> str | None:
        if not isinstance(value, str):
            return None
        title = value.strip()
        if not title or len(title) > 200:
            return None
        return title

    # -- routing ---------------------------------------------------------
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/api/health":
            self._send_json(200, {"ok": True, "clients": presence_count()})
        elif path == "/api/todos":
            name = parse_qs(parsed.query).get("filter", ["all"])[0]
            self._send_json(200, {"todos": STORE.list(name)})
        elif path == "/ws":
            self._handle_websocket()
        elif path == "/" or path == "/index.html":
            self._send_file(STATIC_DIR / "index.html", "text/html; charset=utf-8")
        elif path == "/app.js":
            self._send_file(STATIC_DIR / "app.js", "text/javascript; charset=utf-8")
        elif path == "/style.css":
            self._send_file(STATIC_DIR / "style.css", "text/css; charset=utf-8")
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):
        if urlparse(self.path).path == "/api/todos":
            body = self._read_json_body()
            title = self._clean_title(body.get("title")) if body else None
            if title is None:
                self._send_json(400, {"error": "title is required (1-200 chars)"})
                return
            todo = STORE.create(title)
            broadcast({"type": "created", "todo": todo})
            self._send_json(201, todo)
        elif urlparse(self.path).path == "/api/todos/clear-done":
            removed = STORE.clear_done()
            broadcast({"type": "reset", "todos": STORE.list()})
            self._send_json(200, {"removed": removed})
        else:
            self._send_json(404, {"error": "not found"})

    def do_PATCH(self):
        path = urlparse(self.path).path
        prefix = "/api/todos/"
        if not path.startswith(prefix):
            self._send_json(404, {"error": "not found"})
            return
        todo_id = path[len(prefix):]
        body = self._read_json_body()
        if body is None:
            self._send_json(400, {"error": "invalid JSON body"})
            return
        title = body.get("title")
        if title is not None:
            title = self._clean_title(title)
            if title is None:
                self._send_json(400, {"error": "title is required (1-200 chars)"})
                return
        todo = STORE.update(todo_id, title=title, done=body.get("done"))
        if todo is None:
            self._send_json(404, {"error": "todo not found"})
            return
        broadcast({"type": "updated", "todo": todo})
        self._send_json(200, todo)

    def do_DELETE(self):
        path = urlparse(self.path).path
        prefix = "/api/todos/"
        if not path.startswith(prefix):
            self._send_json(404, {"error": "not found"})
            return
        todo_id = path[len(prefix):]
        if STORE.delete(todo_id):
            broadcast({"type": "deleted", "id": todo_id})
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()
        else:
            self._send_json(404, {"error": "todo not found"})

    # -- websocket -------------------------------------------------------
    def _handle_websocket(self):
        key = self.headers.get("Sec-WebSocket-Key")
        if not key:
            self._send_json(400, {"error": "missing websocket key"})
            return
        self.send_response(101, "Switching Protocols")
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", ws_accept_key(key))
        self.end_headers()

        conn = self.connection
        with CLIENTS_LOCK:
            CLIENTS.add(conn)
        try:
            snapshot = {"type": "snapshot", "todos": STORE.list(), "clients": presence_count()}
            conn.sendall(ws_frame(json.dumps(snapshot).encode()))
            broadcast({"type": "presence", "clients": presence_count()})
            while True:
                frame = ws_read_frame(self.rfile)
                if frame is None:
                    break
                opcode, payload = frame
                if opcode == 8:  # close
                    break
                if opcode == 9:  # ping -> pong
                    conn.sendall(ws_frame(payload, opcode=10))
                elif opcode == 1:  # text: accept {"action": "ping"} keepalive
                    try:
                        msg = json.loads(payload.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        continue
                    if isinstance(msg, dict) and msg.get("action") == "ping":
                        conn.sendall(ws_frame(json.dumps({"type": "pong"}).encode()))
        except (OSError, ConnectionError):
            pass
        finally:
            with CLIENTS_LOCK:
                CLIENTS.discard(conn)
            broadcast({"type": "presence", "clients": presence_count()})


class QuietServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        pass  # closed websockets abort noisily; not actionable


def make_server(port: int) -> ThreadingHTTPServer:
    return QuietServer(("127.0.0.1", port), Handler)


def main():
    port = int(os.environ.get("PORT", "8000"))
    server = make_server(port)
    print(f"Realtime Todo listening on http://127.0.0.1:{port}  (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()
