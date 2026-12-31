# blood-http-stream

Transport-independent incremental HTTP/1 response and Server-Sent Events (SSE) decoding for [Blood](https://github.com/anomalyco/blood) `0.0.28`.

![blood-http-stream pipeline](docs/pipeline.svg)

## What this adds over upstream Blood

Upstream Blood's official `http` package provides head parsing (`http.parse_reply_head`), chunked decoding (`http.ChunkedDecoder`), and the `http.SseEvent` type, along with socket-backed client flows. `blood-http-stream` composes those official primitives into two **transport-independent (sans-I/O) streaming state machines** that open no sockets and let your own event loop, TLS engine (such as [`blood-rustls`](https://github.com/zachgrayio/blood-rustls)), or custom transport drive byte-at-a-time streaming:

- **Incremental HTTP/1 reply framing (`Decoder`)**: handles arbitrary wire chunk splits (including 1-byte reads), automatically skips up to 16 interim `1xx` responses (`100 Continue`, `103 Early Hints`, etc.), stops cleanly at `101 Switching Protocols` or pipelined response boundaries without consuming trailing bytes, supports `HEAD` responses, enforces `max_head` and cumulative decoded `max_body` limits even as the caller drains output, requires explicit EOF (`finish()`) for close-delimited bodies, and **poisons on error** so a failed decoder cannot silently report completion.
- **Incremental WHATWG SSE decoding (`Events`)**: pull-decodes UTF-8 Server-Sent Events one event at a time across arbitrary chunk splits, stripping an optional leading UTF-8 BOM, handling `CR`, `LF`, and `CRLF` line endings, ignoring comments (`: ...`), joining multi-line `data:` payloads with `\n`, tracking persistent `last_event_id` (ignoring NUL-containing IDs) and `retry_ms`, enforcing independent `max_line` and `max_event` byte caps, rejecting invalid UTF-8 in `event`, `id`, and `data` fields, and discarding incomplete final events at EOF.

## Quick start (Blood 0.0.28)

Add `http` and `http_stream` to `package.blood` (keeping `http`'s transitive capability grants in your root manifest):

```blood
Package {
    name: "example"
    toolchain: "0.0.28"
    deps: [
        Dep { name: "http", source: .Blood, caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
        Dep { name: "http_stream", source: .Git { url: "https://github.com/zachgrayio/blood-http-stream.git", tag: "v0.1.0" }, caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
    ]
    grants: [
        Grant { via: ["http", "schedule"], source: .Blood, caps: [.Clock] }
        Grant { via: ["http", "tls"], source: .Blood, caps: [.Fs] }
        Grant { via: ["http", "tls.io"], source: .Blood, caps: [.Fs, .Net] }
    ]
}
```

Save this as `example.blood`, then run `blood pkg lock` and `blood test --frozen`:

```blood
namespace example

test "stream a chunked HTTP/1 response into SSE events" {
    let decoder = http_stream.Decoder.new(1024 * 1024)
    let events = http_stream.Events.new()
    let body = std.bytes.Bytes.new()

    let wire: [u8] =
        "HTTP/1.1 200 OK\r\n"
        .concat("Content-Type: text/event-stream\r\n")
        .concat("Transfer-Encoding: chunked\r\n\r\n")
        .concat("1b\r\nid: 1\nevent: token\ndata: hi\r\n")
        .concat("2\r\n\n\n\r\n")
        .concat("0\r\n\r\n")

    let used = decoder.feed(wire, mut body)?
    assert used == wire.len && decoder.done()
    assert decoder.head() is .Some(h) && h.status == 200
    decoder.finish()?

    let offset = 0u64
    let .Some(ev) = events.next(body.view_of(), mut offset)? else { assert false; return }
    assert ev.id == "1" && ev.event == "token" && ev.data == "hi"
}
```

### Streaming loop pattern

```blood
// Feed incoming transport chunks as they arrive and drain decoded bytes immediately:
let used = decoder.feed(wire_chunk, mut body)?
// Keep wire_chunk[used..] for any pipelined reply or upgraded protocol.
let offset = 0u64
let slice = body.view_of()
while events.next(slice, mut offset)? is .Some(ev) {
    // handle ev.event, ev.data, ev.id, ev.retry
}
body.clear() // Decoder's max_body budget still tracks total decoded bytes across drains.
```

## API overview

| Symbol | Purpose |
| --- | --- |
| `Decoder.new(max_body, head_only = false, max_head = 65536)` | Create a single-response HTTP/1 decoder (`max_body` counts decoded body bytes). |
| `Decoder.feed(src, mut out) -> u64` | Decode from `src`, append body bytes to `out`, return consumed wire length. |
| `Decoder.head() -> Option<http.ReplyHead>` | Final response head (never an interim `1xx` response). |
| `Decoder.done() -> bool` | Whether the full response has been decoded. |
| `Decoder.finish()` | Signal transport EOF (required to close `.UntilClose` replies; fails with `.Truncated` if incomplete). |
| `Events.new(max_line = 65536, max_event = 1048576)` | Create a pull-based SSE parser with configurable line and joined-data limits. |
| `Events.next(src, mut offset) -> Option<http.SseEvent>` | Parse at most one complete event from `src[offset..]`; reset `offset = 0` for each new slice. |
| `Events.last_event_id() -> str` | Most recent valid `id:` value observed on the stream. |
| `Events.retry_ms() -> Option<u64>` | Most recent valid numeric `retry:` value in milliseconds. |
| `Error` | `HeaderLimit`, `InterimLimit`, `BodyLimit`, `InvalidHead`, `InvalidChunk`, `Truncated`, `LineLimit`, `EventLimit`, `Encoding`. |

## Benchmarks

Measured end-to-end chunked HTTP/1 + SSE decoding of 10,000 events (64-byte events, 640 KiB decoded body per pass) compiled with `blood build --release` (`Blood 0.0.28`, `Clang 23.1.8`, `BLOOD_CPU=native`, Intel Core i9-12900H, Linux x86_64):

| Wire chunk size | Wire throughput | SSE body throughput | Event rate |
| ---: | ---: | ---: | ---: |
| 64 B | 294 MB/s | 292 MB/s | 4.57M events/s |
| 4 KiB | 356 MB/s | 354 MB/s | 5.53M events/s |
| 64 KiB | 348 MB/s | 346 MB/s | 5.40M events/s |

## Scope & limits

- Opens no sockets and provides neither a transport nor an HTTP/2 implementation.
- Use one `Decoder` per HTTP/1 reply and discard `Decoder` / `Events` after any error (both remain poisoned once an error occurs).
- `Events` rejects invalid UTF-8 in `event:`, `id:`, and `data:` fields with `Error.Encoding` and ignores invalid UTF-8 in comments or unrecognized fields.
- Because `http_stream` imports `http` types (`http.ReplyHead`, `http.ChunkedDecoder`, `http.SseEvent`), its manifest inherits `http`'s capability declarations even though `http_stream` itself performs no I/O.

## Development

```sh
blood pkg fetch
blood check --frozen
blood lint --frozen
blood test --frozen
```

`package.lock` records pinned package references; dependencies are not vendored.
