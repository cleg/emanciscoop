"""Unix integration checks for Scoop v2. Run python3 tools/test_stdio.py after cargo build --locked."""

import json
import os
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import time
import unittest

SCOOP = Path(__file__).resolve().parents[1] / "target/debug/emanciscoop"


def request(number, size=0):
    return json.dumps({"jsonrpc": "2.0", "id": number, "method": "echo",
                       "params": {"text": "a" * size}}).encode() + b"\n"


class StdioTests(unittest.TestCase):
    def listen(self, port=0):
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        listener.bind(("127.0.0.1", port))
        listener.listen()
        listener.settimeout(4)
        self.listener = listener
        self.port = listener.getsockname()[1]

    def setUp(self):
        self.listen()
        self.proc = subprocess.Popen(
            [SCOOP, "stdio", "--server", "test", "--endpoint", "emancipe",
             "--max-frame-bytes", "8388608", "--", "/bin/cat"],
            env=dict(os.environ, EMANCISCOOP_EMANCIPE_ADDR=f"127.0.0.1:{self.port}",
                     EMANCISCOOP_EMANCIPE_TOKEN="test"),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0,
        )
        self.addCleanup(self.stop)
        self.session_info = self.connect()
        self.started, body = self.next_event()
        self.assertEqual(self.started["kind"], "capture_started")
        self.assertEqual(body, b"")

    def stop(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait(timeout=3)
        self.proc.stdin.close()
        self.proc.stdout.close()

    def connect(self):
        self.peer, _ = self.listener.accept()
        self.addCleanup(self.peer.close)
        self.peer.settimeout(4)
        self.reader = self.peer.makefile("rb")
        self.addCleanup(self.reader.close)
        hello = json.loads(self.reader.readline())
        self.assertEqual(hello, {"type": "hello", "version": 2, "token": "test"})
        self.peer.sendall(b'{"type":"ready","version":2}\n')
        info, body = self.packet()
        self.assertEqual(info["version"], 2)
        self.assertEqual(info["type"], "session_info")
        self.assertEqual(info["transport"], "stdio")
        self.assertEqual(info["payload_bytes"], 0)
        self.assertNotIn("sequence", info)
        self.assertEqual(body, b"")
        return info

    def packet(self):
        line = self.reader.readline()
        self.assertTrue(line.endswith(b"\n"), f"truncated header: {line!r}")
        header = json.loads(line)
        payload_bytes = header["payload_bytes"]
        body = self.reader.read(payload_bytes) if payload_bytes else b""
        self.assertEqual(len(body), payload_bytes)
        return header, body

    def next_event(self):
        while True:
            header, body = self.packet()
            if header["type"] == "agent_update":
                self.assertEqual(header["payload_bytes"], 0)
                self.assertNotIn("sequence", header)
                continue
            self.assertEqual(header["type"], "event")
            return header, body

    def echo(self, data):
        # Pump both pipes even when a single line exceeds pipe capacity.
        sent = 0
        received = bytearray()
        end = time.monotonic() + 5
        while len(received) < len(data):
            remaining = end - time.monotonic()
            self.assertGreater(remaining, 0)
            readable, writable, _ = select.select(
                [self.proc.stdout], [self.proc.stdin] if sent < len(data) else [], [], remaining)
            if writable:
                sent += self.proc.stdin.write(data[sent:sent + select.PIPE_BUF])
            if readable:
                chunk = self.proc.stdout.read(65536)
                self.assertTrue(chunk)
                received.extend(chunk)
        self.assertEqual(received, data)

    def test_idle_fin_with_identity_update_reconnects_and_delivers(self):
        self.peer.shutdown(socket.SHUT_WR)
        time.sleep(0.2)
        init = (b'{"jsonrpc":"2.0","id":1,"method":"initialize",'
                b'"params":{"clientInfo":{"name":"codex-cli"}}}\n')
        self.echo(init)
        info = self.connect()
        self.assertEqual(info["capture_id"], self.session_info["capture_id"])
        self.assertEqual(info["agent"], "Codex")
        self.assertEqual(info["agent_source"], "initialize")
        self.assertGreater(info["agent_revision"], self.session_info["agent_revision"])
        followup = request(2)
        self.echo(followup)
        for seq, expected in enumerate([init, init, followup, followup], start=2):
            header, body = self.next_event()
            self.assertEqual(header["sequence"], seq)
            self.assertEqual(body, expected[:-1])

    def test_order_across_idle_restart_and_half_close(self):
        for i in range(64):
            if i in (16, 32):
                if i == 16:
                    self.reader.close()
                    self.peer.close()
                    self.listener.close()
                    self.listen(self.port)
                else:
                    self.peer.shutdown(socket.SHUT_WR)
                time.sleep(0.2)  # longer than the endpoint's idle threshold
            req = request(i, 4096)
            self.echo(req)
            if i in (16, 32):
                info = self.connect()
                self.assertEqual(info["capture_id"], self.started["capture_id"])
            for j, direction in enumerate(("client_to_server", "server_to_client")):
                event, body = self.next_event()
                self.assertEqual(event["capture_id"], self.started["capture_id"])
                self.assertEqual(event["sequence"], 2 + 2 * i + j)
                self.assertEqual(event["kind"], "frame")
                self.assertEqual(event["direction"], direction)
                self.assertEqual(event["terminator"], "lf")
                self.assertEqual(body, req[:-1])
        self.proc.stdin.close()
        self.assertEqual(self.proc.wait(timeout=2), 0)
        ended, body = self.next_event()
        self.assertEqual(ended["kind"], "capture_ended")
        self.assertEqual(ended["stdout_drain_incomplete"], False)
        self.assertEqual(body, b"")

    def test_reset_mid_record_and_resume(self):
        self.echo(request(1, 2**20))
        self.assertEqual(self.reader.read(1), b"{")
        self.peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.reader.close()
        self.peer.close()
        self.echo(request(2, 4096) * 16)
        self.connect()
        self.echo(request(3))
        last = 1
        for _ in range(36):
            event, body = self.next_event()
            self.assertGreater(event["sequence"], last)
            last = event["sequence"]
            if event["kind"] == "frame" and json.loads(body).get("id") == 3:
                return
        self.fail("missing post-reconnect record")

    def test_stalled_receiver_times_out_and_shutdown_interrupts_handshake(self):
        self.echo(request(1, 2**20) * 3)
        # A second connection proves the blocked send was abandoned.
        retry, _ = self.listener.accept()
        with retry:
            self.proc.stdin.close()
            self.assertEqual(self.proc.wait(timeout=2), 0)

    def test_unavailable_receiver_large_frame_and_eof(self):
        self.listener.close()
        self.reader.close()
        self.peer.close()
        data = request(1, 2**20) + b"\xff\r\nunterminated"
        output, _ = self.proc.communicate(data, timeout=5)
        self.assertEqual(output, data)
        self.assertEqual(self.proc.returncode, 0)

    def test_closed_stdout_stops_child(self):
        self.proc.stdout.close()
        self.proc.stdin.write(request(1))
        self.assertNotEqual(self.proc.wait(timeout=4), 0)

    def test_cancel_with_stalled_stdout(self):
        os.set_blocking(self.proc.stdin.fileno(), False)
        end = time.monotonic() + 3
        while select.select([], [self.proc.stdin], [], 0.1)[1]:
            self.assertLess(time.monotonic(), end)
            self.proc.stdin.write(b"x" * 16384)
        self.assertTrue(select.select([self.proc.stdout], [], [], 1)[0])
        self.proc.terminate()
        self.assertEqual(self.proc.wait(timeout=5), -signal.SIGTERM)


if __name__ == "__main__":
    unittest.main()
