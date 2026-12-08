"""Integration tests for the Realtime Todo server.

Starts the real HTTP+WebSocket server on an ephemeral port and talks to it
with http.client and a raw-socket WebSocket client — the same bytes a browser
would send. Run: python -m unittest discover -s tests -v
"""

import base64
import http.client
import json
import os
import socket
import struct
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import server as srv  # noqa: E402


class Buffer:
    def __init__(self, sock):
        self.sock = sock
        self.buf = bytearray()

    def read_until(self, marker: bytes) -> bytes:
        while marker not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("socket closed")
            self.buf += chunk
        idx = self.buf.index(marker) + len(marker)
        out = bytes(self.buf[:idx])
        del self.buf[:idx]
        return out

    def read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("socket closed")
            self.buf += chunk
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out


class WsClient:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.buf = Buffer(self.sock)
        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            "GET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\n"
            "Connection: Upgrade\r\nSec-WebSocket-Key: " + key + "\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(req.encode())
        head = self.buf.read_until(b"\r\n\r\n").decode()
        assert "101" in head.splitlines()[0], head
        assert "sec-websocket-accept" in head.lower(), head

    def read_message(self, timeout=5):
        self.sock.settimeout(timeout)
        head = self.buf.read_exact(2)
        opcode = head[0] & 0x0F
        length = head[1] & 0x7F
        if length == 126:
            length = struct.unpack(">H", self.buf.read_exact(2))[0]
        elif length == 127:
            length = struct.unpack(">Q", self.buf.read_exact(8))[0]
        payload = self.buf.read_exact(length)
        return opcode, json.loads(payload.decode())

    def read_type(self, wanted, timeout=5):
        for _ in range(20):
            _, msg = self.read_message(timeout=timeout)
            if msg.get("type") == wanted:
                return msg
        raise AssertionError(f"never received {wanted!r}")

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class TodoServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.data_path = Path(cls.tmp.name) / "data.json"
        srv.STORE = srv.TodoStore(cls.data_path)
        cls.httpd = srv.make_server(0)
        cls.port = cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.tmp.cleanup()

    def setUp(self):
        with srv.CLIENTS_LOCK:
            srv.CLIENTS.clear()
        empty = Path(self.tmp.name) / "fresh.json"
        if empty.exists():
            empty.unlink()
        srv.STORE = srv.TodoStore(empty)

    # -- helpers ---------------------------------------------------------
    def http(self, method, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        payload = json.dumps(body) if body is not None else None
        headers = {"Content-Type": "application/json"} if payload else {}
        conn.request(method, path, payload, headers)
        resp = conn.getresponse()
        raw = resp.read()
        conn.close()
        data = json.loads(raw) if raw else None
        return resp.status, data

    # -- REST ------------------------------------------------------------
    def test_health(self):
        status, data = self.http("GET", "/api/health")
        self.assertEqual(status, 200)
        self.assertTrue(data["ok"])

    def test_crud_round_trip(self):
        status, todo = self.http("POST", "/api/todos", {"title": "Write tests"})
        self.assertEqual(status, 201)
        self.assertFalse(todo["done"])

        status, listing = self.http("GET", "/api/todos")
        self.assertEqual([t["id"] for t in listing["todos"]], [todo["id"]])

        status, updated = self.http("PATCH", f"/api/todos/{todo['id']}", {"done": True})
        self.assertEqual(status, 200)
        self.assertTrue(updated["done"])

        status, active = self.http("GET", "/api/todos?filter=active")
        self.assertEqual(active["todos"], [])
        status, done_list = self.http("GET", "/api/todos?filter=done")
        self.assertEqual(len(done_list["todos"]), 1)

        status, _ = self.http("DELETE", f"/api/todos/{todo['id']}")
        self.assertEqual(status, 204)
        status, listing = self.http("GET", "/api/todos")
        self.assertEqual(listing["todos"], [])

    def test_validation(self):
        status, _ = self.http("POST", "/api/todos", {"title": "   "})
        self.assertEqual(status, 400)
        status, _ = self.http("POST", "/api/todos", {})
        self.assertEqual(status, 400)
        status, _ = self.http("PATCH", "/api/todos/nope", {"done": True})
        self.assertEqual(status, 404)
        status, _ = self.http("DELETE", "/api/todos/nope")
        self.assertEqual(status, 404)
        status, _ = self.http("GET", "/definitely-not-a-route")
        self.assertEqual(status, 404)

    def test_persistence_across_reload(self):
        _, todo = self.http("POST", "/api/todos", {"title": "Survive restart"})
        reloaded = srv.TodoStore(srv.STORE.path)
        titles = [t["title"] for t in reloaded.list()]
        self.assertIn("Survive restart", titles)
        self.assertEqual(reloaded.list()[0]["id"], todo["id"])

    def test_concurrent_creates_are_unique(self):
        errors = []

        def worker(i):
            try:
                status, todo = self.http("POST", "/api/todos", {"title": f"task {i}"})
                assert status == 201, status
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        _, listing = self.http("GET", "/api/todos")
        ids = [t["id"] for t in listing["todos"]]
        self.assertEqual(len(ids), 20)
        self.assertEqual(len(set(ids)), 20)

    def test_static_frontend_served(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", "/")
        resp = conn.getresponse()
        body = resp.read().decode()
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertIn("Realtime Todo", body)

    # -- WebSocket ---------------------------------------------------------
    def test_websocket_live_updates(self):
        alice = WsClient(self.port)
        bob = WsClient(self.port)
        try:
            snap_a = alice.read_type("snapshot")
            self.assertIn("todos", snap_a)
            presence = bob.read_type("presence")
            self.assertGreaterEqual(presence["clients"], 1)

            _, todo = self.http("POST", "/api/todos", {"title": "Broadcast me"})
            for client in (alice, bob):
                msg = client.read_type("created")
                self.assertEqual(msg["todo"]["id"], todo["id"])

            self.http("PATCH", f"/api/todos/{todo['id']}", {"done": True})
            for client in (alice, bob):
                msg = client.read_type("updated")
                self.assertTrue(msg["todo"]["done"])

            self.http("DELETE", f"/api/todos/{todo['id']}")
            for client in (alice, bob):
                msg = client.read_type("deleted")
                self.assertEqual(msg["id"], todo["id"])
        finally:
            alice.close()
            bob.close()

    def test_websocket_ping_pong(self):
        client = WsClient(self.port)
        try:
            client.read_type("snapshot")
            mask = os.urandom(4)
            payload = b'{"action": "ping"}'
            masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            frame = bytes([0x81, 0x80 | len(payload)]) + mask + masked
            client.sock.sendall(frame)
            msg = client.read_type("pong")
            self.assertEqual(msg.get("type"), "pong")
        finally:
            client.close()


if __name__ == "__main__":
    unittest.main()
