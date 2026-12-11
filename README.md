# Emanciscoop

Emanciscoop (Scoop) is a lightweight Rust proxy for observing MCP traffic
between a client and a server. It wraps an existing stdio server command and
sends capture records to a local Emancipé receiver using the v1 contract.
The stdio implementation targets macOS and other Unix systems.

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
emanciscoop stdio --server fixture --server-id 73fa314e-148b-4e5a-a158-3db8a003de70 --agent "Codex · Work" --endpoint emancipe -- /absolute/path/to/pipx run --quiet /absolute/path/to/Emancipe/Fixtures/stdio_server.py
```

| Setting | Purpose |
| --- | --- |
| `stdio` | Select the transport. Future transports can define their own flags. |
| `--server <name>` | Required display label, usually the name of the server entry in the MCP client. Nonblank UTF-8, up to 1024 bytes. |
| `--server-id <id>` | Optional stable ID of the saved Emancipé server. Scoop copies the opaque nonblank UTF-8 value into every record, up to 1024 bytes. |
| `--agent <label>` | Optional explicit display label for the agent or profile launching Scoop. Nonblank UTF-8, up to 1024 bytes. When omitted, Scoop auto-detects the agent with priority: `--agent` > MCP `initialize` `params.clientInfo.name` > known parent process ancestors. |
| `--endpoint emancipe` | Select the Emancipé receiver. v1 accepts this flag once. |
| `--include-payloads` | Include redacted JSON-RPC bodies. Metadata capture is the default. |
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
        "/absolute/path/to/Emancipe/Fixtures/stdio_server.py"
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
| Capture | Assign a capture ID and sequence numbers, extract JSON-RPC metadata, and apply the payload policy. |
| Endpoints | Deliver the same versioned record type to enabled destinations. Emancipé is the first destination. It correlates calls and owns its SQLite history. |

Stdio forwards bytes in both directions concurrently. Client EOF closes child
stdin. Scoop drains child stdout and inherits child stderr. It propagates
normal exit codes and re-raises `SIGINT`, `SIGTERM`, `SIGHUP`, and `SIGPIPE`.
For other signals, including crash signals, it exits with `128 + signal`.
After forwarding a shutdown signal, Scoop gives the child up to two seconds
to exit. Both forwarding threads can be woken while waiting on a pipe.
Scoop's own diagnostics use stderr.
Oversized, malformed, and incomplete frames pass through byte for byte.

The transport uses reusable I/O buffers. It records a frame before forwarding
its terminating LF so a response follows its request in the capture sequence.
If a pipe write fails, the capture can therefore contain data that Scoop saw
but the peer did not receive. The capture worker parses, redacts, and serializes
records. A separate worker handles destination I/O and retries. Each queue is
bounded independently by 32 items and 16 MiB of buffer capacity. The
observation queue is lock-free and drops new observations when full without
blocking forwarding. The endpoint queue evicts the oldest items to make room
for newer events, and delivers what remains in FIFO order. Workers and framers
also use temporary buffers in addition to the queues.
Delivery is best effort. Sequence gaps indicate capture losses. In a debug build,
pass `--diagnostics` for queue occupancy in bytes, cumulative drop counters,
and endpoint retry and connection state on stderr. Capture reports are emitted
during traffic at most once every five seconds and once when capture ends.
Scoop interrupts endpoint retry waits at shutdown and gives an available
receiver up to 300 ms to drain queued records.

## Stdio load test

The Python 3 harness launches a synthetic JSON-RPC echo worker through Scoop,
keeps a bounded number of requests in flight, and verifies every response ID
and payload. It samples Scoop's RSS directly on macOS and Linux and uses `ps`
on other Unix systems. In request mode it writes a CSV row every 1,000 validated
responses, at the warmup boundary, and at completion. `--sample-every` changes
the request interval. The CSV contains validated request count, elapsed seconds,
and RSS in bytes. The harness prints its path and keeps it on failure.

```sh
cargo build --locked --release
python3 tools/stdio_load.py --requests 100000
```

The default `--capture offline` enables payload capture with an unreachable
loopback receiver to exercise retries and queue overflow. Use `--capture online`
to run a local mock Emancipé receiver, or `--capture off` for a forwarding
baseline. `--payload-bytes`, `--in-flight`, and
`--max-frame-bytes` control frame size, concurrency, and capture inspection.

```sh
python3 tools/stdio_load.py --capture online --requests 100000
```

The mock receiver performs the v1 handshake and reads JSON Lines on an ephemeral
loopback port. It reports delivered frames in each direction, wire bytes, gaps
in the receive sequence, and lifecycle events. It keeps only counters in memory.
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
python3 tools/stdio_load.py --requests 5000000 --warmup-requests 100000 --sample-every 1000 --max-rss-growth-mib 16
```

Use `--duration` and `--warmup` for time-based checks such as prolonged idle
behavior or reconnect timing. In this mode `--sample-interval` sets the sampling
interval in seconds. To inspect Scoop itself, build with `cargo build --locked`
and pass `--scoop target/debug/emanciscoop --diagnostics` to the harness.

### Stdio benchmark baseline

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

```sh
cargo build --locked --release
python3 tools/stdio_load.py --capture online --requests 5000000 --warmup-requests 100000 --sample-every 1000 --max-rss-growth-mib 16
```

Use `--capture offline` to reproduce the unreachable-receiver scenario.

## Capture records v1

A record is one UTF-8 JSON object. Streams delimit records with a single LF.
The transport forwards MCP frames independently of this representation. Each
serialized record may be at most 8 MiB plus 16 KiB, excluding the LF. Use an
Emancipé build with the matching receive limit for captures with large payloads.

```json
{
  "version": 1,
  "capture_id": "25321d29-8860-4e23-98df-e354fa0f12c6",
  "sequence": 2,
  "timestamp_us": 1796734800123456,
  "transport": "stdio",
  "server": "fixture",
  "server_id": "73fa314e-148b-4e5a-a158-3db8a003de70",
  "agent": "Codex · Work",
  "event": {
    "type": "message",
    "direction": "client_to_server",
    "message_type": "request",
    "rpc_id": 7,
    "method": "tools/call",
    "tool_name": "echo",
    "payload_bytes": 89,
    "payload_status": "omitted"
  }
}
```

| Envelope field | Contract |
| --- | --- |
| `version` | Integer wire version. This contract uses `1`. |
| `capture_id` | UUID string for one proxy invocation in stdio mode. Independent of the server label and any future MCP session ID. |
| `sequence` | Positive integer that starts at 1 and increases strictly within the capture. Dropped ingress observations leave gaps at the drop point. |
| `timestamp_us` | Integer UTC Unix time in microseconds, taken when Scoop observes the frame. Use sequence for ordering. |
| `transport` | Transport identifier. v1 defines `stdio`. |
| `server` | The configured display label. It may repeat across captures. |
| `server_id` | Optional opaque ID of a saved Emancipé server. Present on every event, including `capture_started` and `capture_ended`, when supplied via `--server-id`. |
| `agent` | Optional display label for the hosting agent. Supplied explicitly via `--agent`, or auto-detected from MCP `initialize` `params.clientInfo.name` (highest automatic priority) or known parent process ancestors. Included on events once known; omitted when neither supplied nor detected. |
| `event` | Object discriminated by its `type` field. |

| Event type | Fields beyond `type` |
| --- | --- |
| `capture_started` | None. |
| `agent_detected` | Required `agent` string. Emitted before an `initialize` request when `params.clientInfo.name` establishes or refines an auto-detected agent label (never emitted when `--agent` was set explicitly). |
| `message` | Required `direction` (`client_to_server` or `server_to_client`), `message_type` (`request`, `notification`, `response`, or `error_response`), `payload_bytes` (raw wire byte length of the JSON-RPC frame excluding its line terminator), and `payload_status`. Optional `rpc_id` preserves a string, integer, or explicit null. `method` is present on requests and notifications. `tool_name` is present when known on a `tools/call` request. `result_is_error` reflects a boolean `result.isError` when present, including in metadata mode. `payload` is present only when `payload_status` is `included`. |
| `unparsed_frame` | Required `direction` and `reason` (`invalid_message` for malformed, unterminated, or unsupported frames such as JSON-RPC batch arrays per MCP 2025-06-18, or `frame_too_large` when a frame or its metadata exceeds the size limit). Contains no raw frame bytes. |
| `capture_ended` | Required `reason` (`child_exited`, `spawn_failed`, `io_error`, or `interrupted`). Optional integer `exit_code` or `signal` when available. |

`payload_status` is `omitted` in metadata mode, `included` when a redacted
JSON-RPC object fits the record limit, or `too_large` when the record falls
back to metadata. If oversized metadata still cannot fit, emit a
`frame_too_large` event. When `payload` is included, it is normalized
re-serialized JSON (sorted object keys, standard JSON number representation)
rather than raw wire bytes. Scoop replaces values of known secret-bearing
fields, such as authorization headers, cookies, passwords, credentials, session
IDs, API keys, and tokens, with `[REDACTED]` anywhere in the captured JSON,
including `{"name": "…", "value": "…"}` / `{"key": "…", "value": "…"}` header
pairs. Field matching ignores ASCII case and punctuation. Recognized credential
suffixes also cover prefixed keys such as `openai_api_key` and
`github_access_token`. Generic pagination fields such as `page_token` remain
visible. Free-form payloads can contain sensitive data, which is why body
capture is opt-in. Captures contain neither the endpoint handshake nor child
environment variables.

Consumers should tolerate unknown fields and skip unknown event types in a
supported version. Reject unsupported wire versions. Deduplicate by
`(capture_id, sequence)`. Emancipé associates captures with saved servers by
`server_id`. A capture with a missing or unknown ID appears unlinked. The
display label in `server` is never used for automatic matching. For stdio,
match responses to pending requests by
capture ID, request direction, and the typed request ID. Emancipé stores the exchange under Intercepts and lists matched
`tools/call` exchanges in Logs. A capture ending without a reply leaves an incomplete call.
An RPC error and a successful RPC response carrying a tool error are distinct
when `result_is_error` is available.

## Emancipé endpoint

Emancipé listens on loopback TCP. Scoop sends a JSON Line handshake
(`{"type":"hello","version":1,"token":"…"}`) and waits for
`{"type":"ready","version":1}` before sending capture records. Emancipé closes
the socket on an invalid token or unsupported version. Scoop uses 200 ms
deadlines for connect, reading the handshake reply, and each write. After a
failed connection or write, it discards the failed record and queued backlog,
then retries the connection with exponential backoff from 100 ms to 2 seconds.
The bounded FIFO keeps the most recent records collected since the last failed
attempt and delivers them in order after reconnecting. The endpoint has no
durable replay or per-record
acknowledgments. The handshake token authorizes delivery to Emancipé and is
independent of MCP server credentials.
