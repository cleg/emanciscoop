#!/usr/bin/env python3
"""Drive synthetic JSON-RPC traffic through Scoop and sample its RSS."""

import argparse
from collections import Counter
import csv
import ctypes
import json
import math
import os
from pathlib import Path
import selectors
import socket
import subprocess
import sys
import tempfile
import threading
import time


def echo():
    for line in sys.stdin.buffer:
        request = json.loads(line)
        text = request["params"]["arguments"]["text"]
        response = {"jsonrpc": "2.0", "id": request["id"], "result": {"content": [{"type": "text", "text": text}]}}
        sys.stdout.buffer.write(json.dumps(response, separators=(",", ":")).encode() + b"\n")
        sys.stdout.buffer.flush()


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected an integer greater than zero")
    return number


def positive_seconds(value):
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("expected a finite duration greater than zero")
    return seconds


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scoop", type=Path, default=Path("target/release/emanciscoop"))
    workload = parser.add_mutually_exclusive_group()
    workload.add_argument("--requests", type=positive_int, help="exact number of round trips to validate")
    workload.add_argument("--duration", type=positive_seconds, help="seconds to generate traffic (default: 60)")
    parser.add_argument("--warmup", type=positive_seconds, help="seconds before the RSS baseline in duration mode (default: 10)")
    parser.add_argument("--warmup-requests", type=positive_int, help="validated round trips before the RSS baseline in request mode")
    parser.add_argument("--sample-every", type=positive_int, default=1000, help="responses between RSS samples in request mode")
    parser.add_argument("--sample-interval", type=positive_seconds, default=2, help="seconds between RSS samples in duration mode and progress lines")
    parser.add_argument("--rss-csv", type=Path, help="new CSV path (default: a unique file in target/)")
    parser.add_argument("--diagnostics", action="store_true", help="enable diagnostics in a debug Scoop binary")
    parser.add_argument("--stall-timeout", type=positive_seconds, default=10)
    parser.add_argument("--payload-bytes", type=positive_int, default=4096)
    parser.add_argument("--in-flight", type=positive_int, default=32)
    parser.add_argument("--max-frame-bytes", type=positive_int, default=256 * 1024)
    parser.add_argument("--max-rss-growth-mib", type=positive_int, default=16, help="abort on a confirmed RSS increase above this many MiB (default: 16)")
    parser.add_argument(
        "--capture", choices=("online", "offline", "off"), default="offline",
        help="use a local mock receiver, an unreachable receiver, or disable capture",
    )
    args = parser.parse_args()
    if args.requests is None:
        if args.warmup_requests is not None:
            parser.error("--warmup-requests requires --requests")
        args.duration = args.duration or 60
        args.warmup = args.warmup or 10
        if args.warmup >= args.duration:
            parser.error("--warmup must be shorter than --duration")
    else:
        if args.warmup is not None:
            parser.error("--warmup applies only to duration mode")
        if args.warmup_requests is None:
            args.warmup_requests = min(100_000, args.requests // 10)
        if args.warmup_requests >= args.requests:
            parser.error("--warmup-requests must be lower than --requests")
    return args


def rss_reader(pid):
    if sys.platform == "darwin":
        libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        get_task_info = libproc.proc_pidinfo
        get_task_info.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
        get_task_info.restype = ctypes.c_int

        class ProcTaskInfo(ctypes.Structure):
            # Layout from Darwin's sys/proc_info.h.
            _fields_ = [
                ("virtual_size", ctypes.c_uint64),
                ("resident_size", ctypes.c_uint64),
                ("other_time_fields", ctypes.c_uint64 * 4),
                ("policy_and_counters", ctypes.c_int32 * 12),
            ]

        info = ProcTaskInfo()
        size = ctypes.sizeof(info)

        def read():
            if get_task_info(pid, 4, 0, ctypes.byref(info), size) != size:  # PROC_PIDTASKINFO
                raise OSError(ctypes.get_errno(), f"cannot sample RSS for Scoop PID {pid}")
            return info.resident_size

        return read

    if sys.platform.startswith("linux"):
        statm = Path(f"/proc/{pid}/statm")
        page_size = os.sysconf("SC_PAGE_SIZE")
        return lambda: int(statm.read_text().split()[1]) * page_size

    def read():
        output = subprocess.check_output(
            ["ps", "-o", "rss=", "-p", str(pid)], text=True, timeout=5,
        )
        return int(output.strip()) * 1024

    return read


class CaptureReceiver:
    """Consume the Emancipé capture stream without storing individual records."""

    def __init__(self, listener, token):
        self.listener = listener
        self.token = token
        self.finished = threading.Event()
        self.thread = threading.Thread(target=self.receive, daemon=True)
        self.error = None
        self.capture_id = None
        self.sequence = 0
        self.gaps = 0
        self.wire_bytes = 0
        self.payloads = 0
        self.events = Counter()
        self.directions = Counter()
        self.connections = 0
        self.truncated = 0

    def start(self):
        self.listener.listen()
        self.listener.settimeout(0.1)
        self.thread.start()

    def receive(self):
        try:
            while True:
                try:
                    connection, _ = self.listener.accept()
                except socket.timeout:
                    if self.finished.is_set():
                        return
                    continue
                with connection, connection.makefile("rb") as stream:
                    hello = stream.readline(1025)
                    if not hello.endswith(b"\n") or json.loads(hello) != {
                        "type": "hello", "version": 1, "token": self.token,
                    }:
                        raise ValueError("invalid capture handshake")
                    connection.sendall(b'{"type":"ready","version":1}\n')
                    self.connections += 1
                    self.receive_records(stream)
        except (OSError, ValueError, TypeError, KeyError) as error:
            self.error = error

    def receive_records(self, stream):
        max_line_size = 8 * 1024**2 + 16 * 1024 + 1
        while line := stream.readline(max_line_size + 1):
            if len(line) > max_line_size:
                raise ValueError("capture record exceeds the v1 size limit")
            if not line.endswith(b"\n"):
                self.truncated += 1
                return
            record = json.loads(line)
            if record["version"] != 1 or record["transport"] != "stdio":
                raise ValueError("unexpected capture version or transport")
            if self.capture_id is None:
                self.capture_id = record["capture_id"]
            sequence = record["sequence"]
            if record["capture_id"] != self.capture_id or sequence <= self.sequence:
                raise ValueError("unexpected capture identity or non-increasing sequence")
            self.gaps += sequence - self.sequence - 1
            self.sequence = sequence
            event = record["event"]
            self.events[event["type"]] += 1
            if event["type"] in ("message", "unparsed_frame"):
                self.directions[event["direction"]] += 1
            if event["type"] == "message":
                self.payloads += int(event["payload_status"] == "included")
            self.wire_bytes += len(line)

    def report(self, timeout, round_trips):
        self.finished.set()
        self.thread.join(timeout)
        if self.thread.is_alive():
            raise RuntimeError("capture receiver did not finish draining")
        if self.error is not None:
            raise RuntimeError(f"capture receiver failed: {self.error}")
        requests = self.directions["client_to_server"]
        replies = self.directions["server_to_client"]
        if not self.events["capture_started"] or not requests or not replies:
            raise RuntimeError("capture receiver did not receive a start event and frames in both directions")
        if max(requests, replies) > round_trips:
            raise RuntimeError("capture receiver received more frames than the MCP exchange sent")
        print(
            f"Receiver parsed {sum(self.events.values()):,} capture records "
            f"({self.wire_bytes / 1024**2:.1f} MiB) over {self.connections:,} TCP connections. "
            f"Agent to server {requests:,}/{round_trips:,}, server to agent {replies:,}/{round_trips:,}, "
            f"payloads {self.payloads:,}, unparsed frames {self.events['unparsed_frame']:,}, sequence gaps {self.gaps:,}, "
            f"truncated lines {self.truncated:,}, capture ended {'yes' if self.events['capture_ended'] else 'no'}."
        )


def run_load(args, scoop, csv_file):
    payload = b"x" * args.payload_bytes
    request_body = b',"method":"tools/call","params":{"name":"echo","arguments":{"text":"' + payload + b'"}}}\n'
    response_body = b',"result":{"content":[{"type":"text","text":"' + payload + b'"}]}}\n'
    stdin, stdout = scoop.stdin, scoop.stdout
    os.set_blocking(stdin.fileno(), False)
    os.set_blocking(stdout.fileno(), False)
    start = time.monotonic()
    end = start + args.duration if args.duration is not None else math.inf
    last_response = start
    next_sample = start
    next_progress = start
    last_sample_count = None
    last_rss = 0
    read_rss = rss_reader(scoop.pid)
    writer = csv.writer(csv_file)
    writer.writerow(("validated_requests", "elapsed_seconds", "rss_bytes"))
    baseline = None
    peak = 0
    steady_peak = 0
    budget = args.max_rss_growth_mib * 1024**2
    sent = received = 0
    outgoing = memoryview(b"")
    incoming = bytearray()
    writer_registered = False
    wire_bytes = 0

    def sample(now, warmup_complete):
        nonlocal baseline, peak, steady_peak, last_rss, last_sample_count, next_progress
        rss = read_rss()
        last_rss = rss
        last_sample_count = received
        peak = max(peak, rss)
        writer.writerow((received, f"{now - start:.6f}", rss))
        if now >= next_progress:
            print(f"{now - start:7.1f}s  rss={rss / 1024**2:6.1f} MiB  validated={received}", flush=True)
            next_progress = now + args.sample_interval
        if not warmup_complete or rss == 0:
            return
        if baseline is None:
            baseline = rss
        steady_peak = max(steady_peak, rss)
        if rss - baseline > budget:
            confirmed = read_rss()
            writer.writerow((received, f"{time.monotonic() - start:.6f}", confirmed))
            if confirmed - baseline > budget:
                raise RuntimeError(
                    f"Scoop RSS rose {(confirmed - baseline) / 1024**2:.1f} MiB above the baseline "
                    f"(budget {args.max_rss_growth_mib} MiB, validated={received})"
                )

    with selectors.DefaultSelector() as selector:
        selector.register(stdout, selectors.EVENT_READ, "read")
        while True:
            now = time.monotonic()
            workload_complete = now >= end if args.requests is None else sent >= args.requests
            can_send = not workload_complete and sent - received < args.in_flight
            want_write = bool(outgoing) or can_send

            if now - last_response > args.stall_timeout:
                raise RuntimeError(f"no response for {args.stall_timeout:g}s (sent={sent}, validated={received})")
            if args.duration is not None and now >= next_sample:
                warmup_complete = now - start >= args.warmup
                sample(now, warmup_complete)
                next_sample = now + args.sample_interval
                if not warmup_complete:
                    next_sample = min(next_sample, start + args.warmup)
            if not want_write and workload_complete and sent == received:
                break

            if want_write and not writer_registered:
                selector.register(stdin, selectors.EVENT_WRITE, "write")
                writer_registered = True
            elif not want_write and writer_registered:
                selector.unregister(stdin)
                writer_registered = False

            wake_at = last_response + args.stall_timeout
            if args.duration is not None:
                wake_at = min(wake_at, next_sample)
            timeout = max(0, wake_at - time.monotonic())
            for key, _ in selector.select(timeout):
                if key.data == "write":
                    if not outgoing:
                        if time.monotonic() >= end:
                            continue
                        prefix = f'{{"jsonrpc":"2.0","id":{sent}'.encode()
                        outgoing = memoryview(prefix + request_body)
                    try:
                        count = os.write(stdin.fileno(), outgoing)
                    except BlockingIOError:
                        continue
                    outgoing = outgoing[count:]
                    wire_bytes += count
                    if not outgoing:
                        sent += 1
                    continue

                try:
                    chunk = os.read(stdout.fileno(), 64 * 1024)
                except BlockingIOError:
                    continue
                if not chunk:
                    raise RuntimeError(f"Scoop closed stdout (sent={sent}, validated={received})")
                wire_bytes += len(chunk)
                incoming.extend(chunk)
                while (newline := incoming.find(b"\n")) >= 0:
                    expected = f'{{"jsonrpc":"2.0","id":{received}'.encode() + response_body
                    if received >= sent or incoming[:newline + 1] != expected:
                        raise RuntimeError(f"unexpected response at id={received}")
                    del incoming[:newline + 1]
                    received += 1
                    last_response = time.monotonic()
                    if args.requests is not None:
                        warmed_up = received >= args.warmup_requests
                        if received % args.sample_every == 0 or (warmed_up and baseline is None):
                            sample(last_response, warmed_up)
                if len(incoming) > len(payload) + 128:
                    raise RuntimeError("oversized or unterminated response")

    if received == 0 or incoming or (args.requests is not None and received != args.requests):
        raise RuntimeError("load did not complete with valid responses")
    if last_sample_count != received:
        sample(time.monotonic(), True)
    if baseline is None:
        raise RuntimeError("run finished before a post-warmup RSS baseline was captured")
    growth = steady_peak - baseline
    elapsed = time.monotonic() - start
    print(
        f"Validated {received:,} round trips in {elapsed:.1f}s "
        f"({received / elapsed:,.0f}/s, {wire_bytes / elapsed / 1024**2:.1f} MiB/s combined stdio). "
        f"Scoop RSS baseline {baseline / 1024**2:.1f} MiB, peak {peak / 1024**2:.1f} MiB, "
        f"final {last_rss / 1024**2:.1f} MiB, post-warmup peak growth {growth / 1024**2:.1f} MiB."
    )
    return received


def main():
    if sys.argv[1:] == ["--echo-worker"]:
        echo()
        return

    args = arguments()
    env = os.environ.copy()
    env.pop("EMANCISCOOP_EMANCIPE_ADDR", None)
    env.pop("EMANCISCOOP_EMANCIPE_TOKEN", None)
    command = [
        str(args.scoop.resolve()), "stdio", "--server", "load-test",
        "--endpoint", "emancipe", "--include-payloads",
        "--max-frame-bytes", str(args.max_frame_bytes),
    ]
    if args.diagnostics:
        command.append("--diagnostics")
    command += ["--", sys.executable, str(Path(__file__).resolve()), "--echo-worker"]

    with socket.socket() as listener:
        receiver = None
        if args.capture != "off":
            listener.bind(("127.0.0.1", 0))
            env["EMANCISCOOP_EMANCIPE_ADDR"] = f"127.0.0.1:{listener.getsockname()[1]}"
            env["EMANCISCOOP_EMANCIPE_TOKEN"] = "local-load-test"
            if args.capture == "online":
                receiver = CaptureReceiver(listener, env["EMANCISCOOP_EMANCIPE_TOKEN"])
                receiver.start()
        if args.rss_csv is None:
            directory = Path("target")
            directory.mkdir(exist_ok=True)
            csv_file = tempfile.NamedTemporaryFile(
                mode="w", newline="", dir=directory, prefix="stdio-load-rss-", suffix=".csv", delete=False,
            )
        else:
            csv_file = args.rss_csv.open("x", newline="")
        with csv_file, subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env) as scoop:
            try:
                print(f"RSS CSV: {csv_file.name}", flush=True)
                round_trips = run_load(args, scoop, csv_file)
                scoop.stdin.close()
                if scoop.wait(timeout=args.stall_timeout) != 0:
                    raise RuntimeError(f"Scoop exited with status {scoop.returncode}")
            finally:
                if scoop.poll() is None:
                    scoop.terminate()
                    try:
                        scoop.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        scoop.kill()
        if receiver is not None:
            receiver.report(args.stall_timeout, round_trips)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(f"Load test failed: {error}")
