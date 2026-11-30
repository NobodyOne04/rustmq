# Changelog

## Unreleased

### Added
- HELLO timeout: a connection that doesn't send HELLO within `--hello-timeout-ms` (10 s) is closed
- `rustmq server`, `publish`, `consume` and `status` commands; every server limit is a flag, checked at start
- Typed client in the library (`rustmq::client`): connect, publish, subscribe, next message, ack, stats
- Tests over TCP for FIFO order and for many producers and competing consumers on several queues
- Structured logs (`tracing`, never message bodies) and runtime metrics in the STATS response
- Graceful shutdown: stop accepting, close every connection, wait at most `shutdown_timeout`, then abort
- Resource limits: connections, queues, queue length and total bytes held, each with its own error
- Ack timeout (unacked deliveries go back to the front) and message TTL, both checked by the queue's own task
- TCP server: a reader and a writer task per connection, so a client that stops reading slows only itself
- Queues: one task per queue, FIFO, competing consumers with prefetch, requeue when a consumer leaves
- Wire protocol: JSON frames, HELLO handshake, error codes, documented in `docs/PROTOCOL.md`
- Rust crate skeleton (library + `rustmq` binary) and CI: fmt, clippy, tests
- Project specification in `docs/SPEC.md`, with the agreed clarifications

### Changed
- CI: post opened PRs, merges and CI results to Telegram chats
- The byte limit charges each message 128 bytes on top of its body, so empty messages can't fill memory unchecked
- Typed errors at every edge: `ServerError` from `server::run`, `main` returns a `Result`
- ADRs 0001–0003 rewritten in the new template (purpose, technical details, technologies), with the details of what was built
- Apache-2.0 license: LICENSE file, linked from the README

### Fixed
- Reading a frame no longer overflows when the frame limit is the largest integer
- The client no longer panics when a server announces a `max_frame_size` near the integer limit
- A huge `ttl_ms` (or ack timeout) no longer panics the queue's task and leaves the queue answering INTERNAL
