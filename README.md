# blood-http-stream

Transport-independent incremental HTTP/1 response and SSE decoding for Blood.

Pass wire bytes to `Decoder.feed` and keep any unconsumed suffix. Drain the
output as needed. `head()` returns the final `http.ReplyHead`, not interim
1xx responses. Call `finish` at transport EOF; close-delimited replies need
that signal. A 101 stops at the headers. Use a new decoder per reply and
discard it on error. The limit passed to `new` counts decoded body bytes.

`Events.next` parses an SSE body one event at a time. Keep the offset for the
same slice and reset it to zero for a new slice. The default limits are 64 KiB
per line and 1 MiB per joined event payload; both are configurable. Invalid
UTF-8 in dispatched data is an error. Incomplete final events are not emitted.

The adapter opens no sockets. It uses the official HTTP head parser, chunk
framing and event types. Its manifest inherits the capability requirements of
`http`; keep grants in your root manifest. This package provides neither a
transport nor an HTTP/2 implementation.

## Use with stock Blood 0.0.28

In a fresh project, save this as `package.blood`:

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

test "response data to event stream" {
    let decoder = http_stream.Decoder.new(1024)
    let body = std.bytes.Bytes.new()
    let _ = decoder.feed(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\ndata: hi\n\n", mut body)?
    decoder.finish()?
    let events = http_stream.Events.new()
    let i = 0u64
    assert events.next(body.view_of(), mut i)? is .Some(e) && e.data == "hi"
}
```

## Develop

```sh
blood pkg fetch
blood check --frozen
blood lint --frozen
blood test --frozen
```

The dependency lock records package references; dependencies are not vendored.
