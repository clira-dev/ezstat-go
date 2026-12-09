# EzStat Go SDK

Simple stat tracking for your Go applications.

## Installation

```bash
go get github.com/clira-dev/ezstat-go
```

## Usage

```go
package main

import (
    "github.com/clira-dev/ezstat-go"
)

func main() {
    // Initialize with your API key
    client := ezstat.NewClient("your_api_key_here")

    // Track counts (increment by 1)
    client.Count("page_views", 1)
    client.Count("api_requests", 1)

    // Track counts with increment
    client.Count("user_signups", 5)

    // Track values
    client.Value("load_time", 42.5)
    client.Value("response_size", 1024)
    client.Value("temperature", 23.7)
}
```

## Security note

Without batching, each point is sent as an HTTP `POST` to `https://api.ezstat.dev/ez` with the
key and the point in the form-encoded body, never in the URL. A refusal that arrives as HTTP 200
with `{"status":"error","msg":"..."}` is returned as an error. The error text never contains your
API key.

## Connections

Without batching, a client keeps its connections to the API open and reuses them for the next
points, so a program that records many points does not pay for a new TCP and TLS connection each
time. Each client has its own transport (up to 32 idle connections, closed after 15 seconds
idle, before a server's own idle limit). `Close()` closes the idle ones; the client still works
afterwards. Set `Options{DisableKeepAlive: true}` to open a new connection for every point. What
0.2.2 changes against 0.2.1: 0.2.1 also reused connections for sends one after another, through the
process-wide default transport; now each client has its own transport (15 s idle limit, up to 32
idle connections) that `Close()` closes.

If a reused connection breaks after the request was written, the point may already be stored, so
the client does not send it again: the call returns an error and `Stats().Failed` counts it.

## Endpoint

The default base URL is the batch endpoint `https://api.ezstat.dev/api/ez` (a trailing slash is
ignored); without batching a point is posted to `https://api.ezstat.dev/ez`. Any other base URL is
used as given for both. A proxy or a self-hosted server that only routes `/api/ez` needs a base URL
that does not end in `/api/ez`.

## Async Methods (Fire-and-Forget)

For high-performance scenarios where you don't want tracking to block your application:

```go
// These return immediately without waiting for the API response
client.CountAsync("page_views", 1)
client.ValueAsync("load_time", 42.5)
```

## Batching (optional)

By default each `Count` and `Value` call sends one request, exactly as before.

Turn on batching to send many points in one request:

```go
client := ezstat.NewClientWithOptions("your_api_key_here", ezstat.Options{Batch: true})
defer client.Close()
```

Go has no exit hook: call `defer client.Close()` in `main`, so the points still waiting are
sent before your program exits.

With batching on:

- Points are kept in memory and sent together. A batch is sent when it holds 100 points,
  when it reaches 7 KB, or when its oldest point is one second old, whichever comes first.
- Points still waiting are sent when you call `client.Close()`, for example with `defer` in
  `main` or when a worker shuts down. Call `client.Flush()` to send them now and keep going.
- Batches reuse one open connection.
- Up to 10,000 points can wait. If more arrive, for example while the network is down, the
  oldest are dropped and counted.
- A batch is sent again only when nothing from it was stored: when the server answers 503 or
  429 with a `Retry-After` header (the client waits that long, up to 300 seconds, plus up to
  one second), or when the connection could not be opened. Only a failure to connect is
  retried besides those two answers, and a dial never waits longer than the request timeout.
  Each batch is tried at most three times. A batch that timed out or lost its connection is
  not sent again, because it may already be stored.
- `Count` and `Value` return `nil` when the point is queued. `CountAsync` and `ValueAsync`
  queue the point the same way.
- `client.Stats()` returns how many points were sent, failed and dropped. Without batching
  `Sent` counts the points the server answered with HTTP 200; with batching on it counts the
  points the server accepted.
- Your API key never appears in an error message or a log line, and the printed form of a
  client (`fmt.Printf("%v", client)`) never shows it either. Set `Options.Logger` to get one
  line for each point the client refuses and each batch it could not send; without it the
  client logs nothing, and `Close` then writes one line to standard error with the number of
  points it could not send.

Good to know:

- The server stores a batch whole or not at all. The client checks each stat name and number
  before queueing it, so one invalid point does not hold back the others; `Count` and `Value`
  return an error wrapping `ErrInvalidPoint` for a point they refuse. Use each stat name for
  one kind of point: counts or values.
- Each point is timed when its batch arrives, normally within about a second of the call.
- Create one client and reuse it. If a program ends without calling `Close`, for example when
  it is killed, or when it calls `os.Exit` or `log.Fatal` (these skip deferred calls), the
  points still waiting in it are lost.

## API

### `NewClient(apiKey string) *Client`

Creates a new EzStat client.

- `apiKey` (string): Your EzStat API key

### `client.Count(stat string, count int) error`

Increment a stat by a count.

- `stat` (string): Stat name
- `count` (int): Amount to increment

### `client.Value(stat string, value float64) error`

Record a value for a stat.

- `stat` (string): Stat name
- `value` (float64): Value to record

### `client.SetTimeout(timeout time.Duration)`

Configure the request timeout.

- `timeout` (time.Duration): Request timeout (default: 5 seconds). A timeout of 0 or less
  means no request timeout and a 5 second budget for `Flush` and `Close`.

### `NewClientWithOptions(apiKey string, opts Options) *Client`

Creates a new EzStat client with options. With the zero `Options` it is the same as
`NewClient`.

- `apiKey` (string): Your EzStat API key
- `opts.Batch` (bool): Send points in batches (see above). Off unless set.
- `opts.Timeout` (time.Duration): Request timeout. Zero means the default, 5 seconds. With
  batching on, `Flush` and `Close` also spend at most this long sending the points still
  waiting.
- A `Client` value can be copied: it holds no lock by value, so `go vet` does not flag it.
- `opts.BaseURL` (string): Where points are sent. Empty means the default.
- `opts.Logger` (*log.Logger): With batching on, gets one line for each point the client
  refuses and each batch it could not send. A closed client logs its refusal once, however
  many later points it refuses; every refused point is still counted in `Stats().Failed`.
  Nil means no logging.

### `client.Flush() error`

Sends the points queued so far, spending at most the request timeout on it. It never waits
longer: it does not queue behind the background sender past that, it does not sleep out a
`Retry-After` past that, and a batch it could not start stays queued at the front. Returns an
error if some of the points it sent were not accepted. Without batching it does nothing.
While `Close` is running, and after it, `Flush` waits for it and returns what it returned.

### `client.Close() error`

Sends the points still queued, spending at most the request timeout on it, and stops
batching. Points it could not send in that time are counted as failed, and `Close` returns
an error if some of the points still queued were not sent. After `Close`, `Count` and
`Value` return `ErrClosed`. Safe to call more than once: a second or concurrent `Close` waits
for the first and returns what it returned. Without batching it does nothing.

### `client.Stats() Stats`

Returns how many points were sent, failed and dropped so far, as
`Stats{Sent, Failed, Dropped int64}`. It counts without batching too; `Dropped` stays zero
there.

### `ErrClosed`, `ErrInvalidPoint`

With batching on, a point recorded after `Close` returns `ErrClosed`, and a point the client
refuses returns an error wrapping `ErrInvalidPoint`; check them with `errors.Is`.

## Error Handling

The SDK returns errors for network failures or non-200 responses. Use async methods if you want fire-and-forget behavior:

```go
if err := client.Count("page_views", 1); err != nil {
    log.Printf("tracking failed: %v", err)
}
```

With batching on, `Count` and `Value` return an error only for a point they refuse or after
`Close`. Points that could not be sent are counted in `client.Stats()` and logged to
`Options.Logger`; `Flush` and `Close` also return an error when some of the points they
handle are not sent.

## Known limitations

- A logger whose writer records points on an EzStat client, or calls the client's `Count` or
  `Value`, calls back into the SDK from inside the logger. `log.Logger` holds its own lock
  while it calls the writer, so a line the SDK writes from inside that callback would wait
  for a lock the same goroutine already holds. To avoid that, each SDK line waits at most 2
  seconds behind other EzStat lines for its turn to write, and is dropped if it does not get
  it. Once it has its turn, it can still wait on the logger's own lock, for example behind
  the application's own writes to the same logger. The points involved are still counted.
  `client.DroppedLogLines()` returns how many lines were dropped this way. Lines from normal
  use, where the writer does not call back into the SDK, are dropped this way only if a line
  waits more than 2 seconds behind other EzStat lines and a slow writer.
- If the application writes to the same `*log.Logger` itself (for example `logger.Print`) and
  that logger's writer records a point on a closed client, the application's write can hang.
  The SDK cannot see a line it did not write, so this applies to any writer that records
  points. Do not record points from the writer of a logger the application also writes to.

## Requirements

- Go 1.18+
- No external dependencies (uses stdlib only)

## License

MIT
