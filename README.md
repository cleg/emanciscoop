# Emanciscoop

Emanciscoop (Scoop) is a lightweight Rust proxy for observing MCP traffic
between a client and a server. It wraps an existing stdio server command and
sends raw, unmasked capture frames to a local Emancipé receiver using the v2
contract. The stdio implementation targets macOS and other Unix systems.

```sh
cargo build --locked
```

## Configuration

The MCP client's existing server entry is the configuration source for the
child command, arguments, working directory, and server environment. Change
the executable to `emanciscoop` and put the original command and arguments
after `--`. Scoop launches the child directly, so each argument keeps its
original boundary. Its endpoint address and token come from the environment.
There is no separate configuration file in v1.

```text
emanciscoop stdio --server fixture --server-id 73fa314e-148b-4e5a-a158-3db8a003de70 --agent "Codex · Work" --endpoint emancipe -- /absolute/path/to/pipx run --quiet /absolute/path/to/Emancipe/Fixtures/fixture_server.py
```

| Setting | Purpose |
| --- | --- |
| `stdio` | Select the transport. Future transports can define their own flags. |
| `--server <name>` | Required display label, usually the name of the server entry in the MCP client. Nonblank UTF-8, up to 1024 bytes. |
| `--server-id <id>` | Optional stable ID of the saved Emancipé server. Scoop copies the opaque nonblank UTF-8 value into every record, up to 1024 bytes. |
| `--agent <label>` | Optional explicit display label for the agent or profile launching Scoop. Nonblank UTF-8, up to 1024 bytes. When omitted, Scoop auto-detects the agent with priority: `--agent` > MCP `initialize` `params.clientInfo.name` > known parent process ancestors. |
| `--endpoint emancipe` | Select the Emancipé receiver. Required once. |
| `--max-frame-bytes <bytes>` | Set the maximum stdio frame size to inspect. The default is 262144 bytes (256 KiB). Choose a value from 1 to 8388608 bytes (8 MiB). The limit excludes the LF or CRLF terminator. |
| `--diagnostics` | Enable capture queue, drop, and endpoint status reports on stderr in debug builds. Accepted and ignored with a single stderr notice in release builds. |
| `--version`, `-V` | Print the Scoop version and git revision, then exit. |
| `EMANCISCOOP_EMANCIPE_ADDR` | Numeric loopback IP and nonzero port of the receiver opened by Emancipé, for example `127.0.0.1:49152` or `[::1]:49152`. |
| `EMANCISCOOP_EMANCIPE_TOKEN` | Token issued by Emancipé for the current listener. Nonblank UTF-8, up to 4096 bytes. |

For a client that accepts an `mcpServers` map, the server entry looks like this
once the endpoint variables are in the environment in which it launches Scoop.

```json
{
  "mcpServers": {
    "fixture": {
      "command": "/absolute/path/to/emanciscoop",
      "args": [
        "stdio", "--server", "fixture",
        "--server-id", "73fa314e-148b-4e5a-a158-3db8a003de70",
        "--agent", "Codex · Work",
        "--endpoint", "emancipe",
        "--", "/absolute/path/to/pipx", "run", "--quiet",
        "/absolute/path/to/Emancipe/Fixtures/fixture_server.py"
      ]
    }
  }
}
```

Supply the endpoint variables through the client's per-server environment or
the environment used to start the client. Keep the token out of shared
configuration. Scoop removes both endpoint variables from the child's
environment. Existing server credentials stay in the server's launch
environment and are never read by the endpoint code.

Invalid CLI arguments cause a usage error before launch. If the endpoint
settings are missing or invalid, Scoop reports the capture failure on stderr
and still runs the MCP server. If the listener is down, the endpoint worker
retries with backoff. A listener restart that changes the address or token
requires updating the launch environment and restarting the wrapper.

## Architecture

| Layer | Responsibility |
| --- | --- |
| CLI | Parse the transport, server label and optional ID, command, and selected endpoint at startup. |
| Transport | Forward both directions concurrently, observe complete transport frames, and report shutdown. Stdio owns the child process and uses newline framing. A later Streamable HTTP transport can produce records from HTTP exchanges and SSE messages. |
| Capture | Assign a capture ID and sequence numbers, track agent identity (including a bounded startup `initialize` probe), and serialize v2 frame headers without rewriting MCP bodies. |
| Endpoints | Deliver the same versioned record type to enabled destinations. Emancipé is the first destination. It correlates calls and owns its SQLite history. |

Stdio forwards bytes in both directions concurrently. Client EOF closes child
stdin. Scoop drains child stdout and inherits child stderr. It propagates
normal exit codes and re-raises `SIGINT`, `SIGTERM`, `SIGHUP`, and `SIGPIPE`.
For other signals, including crash signals, it exits with `128 + signal`.
After forwarding a shutdown signal, Scoop gives the child up to two seconds
to exit. Both forwarding threads can be woken while waiting on a pipe.
On macOS, Scoop uses kqueue to wait for either cancellation or writable
space on a stdout pipe. As the sole MCP writer, it can write up to the
reported free space without changing inherited file flags. Other outputs
and platforms retain the poll and PIPE_BUF fallback.
Scoop's own diagnostics use stderr.
Oversized, malformed, and incomplete frames pass through byte for byte.

The transport uses reusable I/O buffers. It records a frame before forwarding
its terminating LF so a response follows its request in the capture sequence.
If a pipe write fails, the capture can therefore contain data that Scoop saw
but the peer did not receive. The capture worker serializes v2 headers and
passes raw, unmasked frame bodies (within `--max-frame-bytes`) to the endpoint
worker. A separate worker handles destination I/O and retries. Each queue is
bounded independently by 32 items and 16 MiB of buffer capacity. The
observation queue drops new observations when full without blocking forwarding
and accounts for drops in enqueue order across both producers. A separate
bounded startup buffer (up to 8 client frames and 8 MiB) lets the capture worker
inspect `initialize.params.clientInfo.name` even under ingress pressure or while
Emancipé is offline. The endpoint queue evicts the oldest items to make room
for newer events, delivers what remains in FIFO order, and keeps the latest
agent identity outside the evictable event queue. Workers and framers also use
temporary buffers in addition to the queues.
Delivery is best effort. Sequence gaps indicate capture losses. In a debug build,
pass `--diagnostics` for queue occupancy in bytes, cumulative drop counters,
and endpoint retry and connection state on stderr. Capture reports are emitted
during traffic at most once every five seconds and once when capture ends.
Scoop interrupts endpoint retry waits at shutdown and gives an available
receiver up to 300 ms to drain queued records.

Run `cargo test --locked` for unit tests. After `cargo build --locked`,
run `python3 tools/test_stdio.py` for Unix pipe and loopback TCP checks.

## Stdio load test

The [Rust harness](examples/stdio_load/main.rs) launches a synthetic JSON-RPC
echo worker through Scoop. The worker checks each request byte for byte and
returns the matching response. The client validates the entire response,
including its ID, payload and LF. Both sides reuse buffers and keep a bounded
number of requests in flight. The harness samples Scoop's RSS directly on macOS and Linux and uses `ps`
on other Unix systems. In request mode it writes a CSV row every 1,000 validated
responses, at the warmup boundary, and at completion. `--sample-every` changes
the request interval. The CSV contains validated request count, elapsed seconds,
and RSS in bytes. The harness prints its path and keeps it on failure.

```sh
cargo build --locked --release --bin emanciscoop --example stdio_load
target/release/examples/stdio_load --requests 100000
```

The default `--capture offline` enables payload capture with an unreachable
loopback receiver to exercise retries and queue overflow. Use `--capture online`
to run a local mock Emancipé receiver, or `--capture off` for a forwarding
baseline. Use `--direct` to run the same worker without Scoop. This disables
capture and samples the worker's RSS. `--payload-bytes`, `--in-flight`, and
`--max-frame-bytes` control frame size, concurrency, and capture inspection.

```sh
target/release/examples/stdio_load --capture online --requests 100000
target/release/examples/stdio_load --capture off --requests 100000
target/release/examples/stdio_load --direct --requests 100000
```

The mock receiver runs on a dedicated Rust thread. It performs the v2 handshake
and reads length-prefixed v2 frames on an ephemeral loopback port. It reports
delivered events, state frames, wire bytes, sequence gaps and lifecycle events. Missing
frames are counted against twice the validated round trips, so the total can
include tail loss even when no later record exposes a sequence gap.
Capture drops are reported separately from MCP delivery, which still requires
every echo response to match. The mock exercises TCP capture delivery. SQLite
and the macOS app are outside the harness.

For an intensive run, choose a fixed request count. Each completed round trip
accounts for two stdio messages. With an offline receiver, this exercises Scoop's
forwarding and capture queues under sustained load. The RSS budget applies to
sampled growth above the warmup reading and defaults to 16 MiB. The harness
immediately samples again after a breach and aborts if the second reading
confirms it. Pass `--rss-csv` to choose a new output file.

```sh
target/release/examples/stdio_load --requests 5000000 --warmup-requests 100000 --sample-every 1000 --max-rss-growth-mib 16
```

Without `--requests`, the harness sends traffic for `--duration` seconds
(default 60), then drains outstanding replies. The RSS baseline is taken
after `--warmup` seconds (default 10). Throughput includes warmup in both
modes. `--sample-interval` sets the timed sampling interval in seconds.
Use `--help` for all options. To inspect Scoop itself, build with `cargo build --locked`
and pass `--scoop target/debug/emanciscoop --diagnostics` to the harness.

See the [v2 Rust benchmark](benchmarks/stdio-v2-2026-12-14/summary.md) for forwarding rates, capture losses and sampled memory across three release builds.

### Historical Python benchmark baseline

The following measurements used the Python harness available at
`4b356ad:tools/stdio_load.py`. Its echo worker parsed and serialized JSON
for every request, and the client and online receiver shared the Python GIL.
The Rust harness can offer a higher message rate. Compare throughput and
capture loss within the same harness and workload.

On 2026-12-09, three release-build runs on macOS arm64 each completed 5 million
validated stdio round trips. Each used 4 KiB payloads, up to 32 requests in
flight, a 100,000-response warmup, and one RSS sample per 1,000 responses.

| Revision and capture scenario | Elapsed | RSS after warmup | Peak and final RSS | Capture sequence gaps |
| --- | ---: | ---: | ---: | ---: |
| `11bbb48`, receiver unreachable ([CSV](benchmarks/stdio-2026-12-09/initial-offline.csv)) | 109.6 s | 3.25 MiB | 3.61 MiB | No receiver |
| `11bbb48`, loopback mock Emancipé ([CSV](benchmarks/stdio-2026-12-09/initial-online.csv)) | 201.1 s | 3.03 MiB | 3.44 MiB | 1,965 (0.01965%) |
| Stdio hardening, loopback mock Emancipé ([CSV](benchmarks/stdio-2026-12-09/hardened-online.csv)) | 200.3 s | 3.25 MiB | 3.36 MiB | 3,320 (0.03320%) |

The stdio hardening run was built from the source in the commit that adds
these CSV files. The mock received both lifecycle records in each online run.
During the last million round trips, RSS was 3.61 MiB offline, 3.44 MiB in the
initial online run, and 3.34–3.36 MiB in the hardened run. The gap percentages
use the 10 million request and response messages as the denominator. These
runs cover high-volume forwarding and capture delivery. Time-dependent memory
behavior and the real Emancipé SQLite receiver are outside this benchmark.

The [December 14 follow-up](benchmarks/stdio-production-fix-2026-12-14/summary.md)
compares the endpoint and stdout changes with earlier revisions. It reports
the original harness and the separate receiver process independently.

## Capture wire contract v2

After the handshake, Scoop sends length-prefixed frames for both connection
state and sequenced events:

```text
[UTF-8 JSON header][LF][exactly payload_bytes bytes][next header…]
```

Each header is at most 32 KiB excluding LF and each body is at most 8 MiB.
Captured stdio bodies are delivered byte for byte, unmasked (including
credentials and sensitive fields), excluding the trailing LF or CRLF delimiter.
Endpoint handshake credentials and child environment variables are never
captured, and Scoop diagnostics never log raw payloads.

### Connection state (`session_info`, `agent_update`)

State frames always have `payload_bytes: 0` and omit `sequence` and
`timestamp_us`. They never consume sequence numbers.

- `session_info`: Sent once immediately after every `ready` before any events.
  Carries `version: 2`, `type: "session_info"`, `capture_id`, `transport`
  (`"stdio"`), `server`, optional `server_id`, `agent` (string or `null`),
  `agent_source` (`"explicit"`, `"initialize"`, `"ancestor"`, or `"unknown"`),
  `agent_revision` (nonnegative integer), and `payload_bytes: 0`.
- `agent_update`: Sent when `agent_revision` advances on an established
  connection. Carries `version: 2`, `type: "agent_update"`, `capture_id`,
  `agent`, `agent_source`, `agent_revision`, and `payload_bytes: 0`.

### Sequenced events (`type: "event"`)

Event headers carry `version: 2`, `type: "event"`, `capture_id`, positive
`sequence` (starting at 1 and continuing across reconnects), UTC
`timestamp_us`, `kind`, kind-specific fields, and `payload_bytes`:

| Event `kind` | Body and additional fields |
| --- | --- |
| `capture_started` | Zero bytes. Sent once per capture, never synthesized on reconnect. |
| `frame` | Original stdio bytes excluding LF or CRLF. Requires `direction` (`client_to_server` or `server_to_client`), `terminator` (`lf` or `crlf`), and `observed_bytes == payload_bytes`. Empty lines are frames. |
| `omitted` | Zero bytes. Requires `direction`, `observed_bytes`, `terminator` (`lf`, `crlf`, or `none`), and `reason` (`frame_too_large` or `incomplete`). |
| `capture_ended` | Zero bytes. Requires `reason` (`child_exited`, `spawn_failed`, `io_error`, or `interrupted`), optional `exit_code` or `signal`, and required boolean `stdout_drain_incomplete`. |

Emancipé decodes JSON-RPC messages from raw `frame` bodies, deduplicates by
`(capture_id, sequence)`, associates captures with saved servers by
`server_id`, and correlates `tools/call` exchanges by typed request ID.

## Emancipé endpoint

Emancipé listens on loopback TCP. Scoop sends a JSON Line handshake
(`{"type":"hello","version":2,"token":"…"}`) and waits for
`{"type":"ready","version":2}` before sending `session_info` and capture
frames. Emancipé closes the socket on an invalid token, unsupported version,
malformed header, or truncated body. Scoop uses 200 ms deadlines for connect,
reading the handshake reply, and each complete frame. The header, body and
all partial writes share one frame deadline. After a failed connection or
write, it discards the failed frame and queued backlog, then retries with
exponential backoff from 100 ms to 2 seconds and sends a fresh `session_info`
after reconnecting.

After at least 100 ms without a successful write on an established stream,
Scoop checks for closure before the next send. A TCP half-close after the
handshake triggers a new handshake and a fresh identity snapshot even when
only the agent identity changed. Scoop retains an unsent event. A failed partial
frame is never continued on another stream. Receivers discard partial input and
deduplicate events by `(capture_id, sequence)`.

The handshake token authorizes delivery to Emancipé and is
independent of MCP server credentials.
