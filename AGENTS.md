# Emanciscoop

Emanciscoop (Scoop) is a Rust CLI that observes MCP traffic while forwarding it
between a client and a server. The [README](README.md) defines the architecture,
CLI configuration, and capture record contract.

- Keep transport forwarding independent of event delivery. Preserve the child's
  MCP bytes, argument boundaries, working directory, stderr, and exit behavior.
- Keep transport framing, capture records, and destination code in separate
  modules as they are implemented. Add transports and endpoints without
  coupling either side to Emancipé or its history database.
- Treat capture work as best effort. Bound frame inspection and endpoint
  queues by size. Keep serialization, retries, and destination I/O off the
  forwarding path. Keep dependencies small and reuse buffers where practical.
- Reserve stdout for the server's MCP traffic. Keep authentication material,
  child environment values, and raw diagnostic payloads out of Scoop's own
  diagnostics. Scoop v2 delivers raw, unmasked MCP frame bodies byte for byte
  within the configured inspection limit.
- Update the README alongside changes to flags, environment variables, or the
  capture contract. Keep `Cargo.lock` under version control.

Run `cargo fmt --check` and `cargo build --locked` after Rust changes. Add or run
tests only when explicitly requested.
