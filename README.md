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
    // Initialize with your API key. Batching is on: Close sends what is still waiting.
    client := ezstat.NewClient("your_api_key_here")
    defer client.Close()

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

## Batching (on by default)

Since 0.4.0, `Count` and `Value` keep points in memory and send them together. Go has no exit
hook: call `defer client.Close()` in `main`, so the points still waiting are sent before your
program exits. To send each point in its own request, as 0.2 did by default:

```go
client := ezstat.NewClientWithOptions("your_api_key_here", ezstat.Options{DisableBatching: true})
```

With batching on:

<- A batch is sent when its oldest point has waited the flush interval (10 seconds by
  default), or at once when the waiting points reach 1,000 points or 64 KiB of JSON,
  whichever comes first. A request never carries more than 1,000 points (the server takes at
  most 1,000 points or 1,000,000 bytes per request) or 64 KiB of JSON; more points are split.
  With typical points (50 to 90 bytes each) the 64 KiB cap is usually reached first.
- The flush interval is configurable per client: `Options{FlushInterval: 5 * time.Second}`
  sends a batch when its oldest point has waited that long. More than 30 seconds is clamped
  to 30 seconds; zero or negative means the default of 10 seconds. `Options{Fast: true}` uses
  a 1 second flush interval instead, and an explicit `FlushInterval` wins over it.
- The timed flush is spread by `Options.FlushJitter` (default 0.2): each timed flush waits the
  flush interval in use times a factor drawn uniformly between 0.8 and 1.2 (8 to 12 seconds by
  default, 0.8 to 1.2 seconds in fast mode), drawn again for every flush, so processes started
  together do not all flush at the same moment. `Options.FlushJitter` sets the spread: a
  pointer to `0` turns it off (the wait is then exactly the flush interval), values above 0.5
  count as 0.5. The jittered wait is not clamped to 30 seconds: a 30 second interval may wait
  up to 36 seconds. A full batch (1,000 points or 64 KiB), `Flush()`, `Close()` and retries
  never wait for it.
- Points still waiting are sent when you call `client.Close()`, for example with `defer` in
  `main` or when a worker shuts down. Call `client.Flush()` to send them now and keep going.
- A batch of 10 points or more is compressed with zstd (level 3); smaller batches go
  uncompressed. If the server answers 415, or 400 to a compressed body, the same batch is sent
  again uncompressed and the client stops compressing. `Options.DisableCompression` turns
  compression off.
- Each point carries the second it was recorded (`t`). Each batch carries one batch id
  (`"batch": "<sender>:<seq>"`, also sent as the `X-Ez-Batch-Id` header), and each point an
  `ikey` derived from it. A retry sends the same bytes, so a batch that was partly stored before
  an error is not stored twice.
- A batch is retried on 502 and 504, on a timeout and on a lost or refused connection, and on
  429 or 503 (a usable `Retry-After` header, in seconds or as an HTTP date, is honoured). A 429
  or 503 without one is retried with the same backoff; after the last try the batch is not
  failed and not lost: its points go back to the front of the buffer, in order and with their
  own `t`, and the client rests another backoff step before sending again. They are dropped
  (and counted as dropped) only if the buffer is full. An answer whose body says "do not retry" (any case, first 64 KiB) is final whatever its
  status. Retries use exponential backoff and jitter (0.5 s doubling, at most 30 s between
  tries; a `Retry-After` is honoured, up to 300 seconds), and a dial never waits longer than
  the request timeout. Each batch is tried at most five times (`Options.MaxTries`). Any other
  answer, 4xx included, is not retried.
- A batch can be too heavy for the server's per-minute budget, so that it gets 429 with
  `Retry-After` on every try. When a batch of more than 100 points gets such a 429, the client
  lowers its batch size cap from 1,000 to 100 points for the rest of its life and puts the
  points back at the front of the buffer, in order and with the time they were recorded. They
  leave again in batches of at most 100 points; they are not counted as failed or dropped
  (the buffer bound still applies). A 429 for a batch of 100 points or fewer is retried as
  usual. `client.BatchPointsCap()` returns the current cap.
- Batches reuse one open connection.
- Up to 10,000 points can wait. If more arrive, for example while the network is down, the
  oldest are dropped, counted in `client.Stats().Dropped` (also `client.Dropped()`), and passed
  to `Options.OnDrop(n, total)` when you set it.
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

- Alert delay can be up to the flush interval; use fast mode for alert-critical keys.
- Flush times are randomized by up to 20% to spread load.
- Points still in the buffer when the process is killed or ends without a normal exit are not sent unless flush or close was called first.
- The server stores a batch whole or not at all. The client checks each stat name and number
  before queueing it, so one invalid point does not hold back the others; `Count` and `Value`
  return an error wrapping `ErrInvalidPoint` for a point they refuse. Use each stat name for
  one kind of point: counts or values.
- Each point is timed when it is recorded (whole seconds, from this machine's clock).
- Create one client and reuse it. If a program ends without calling `Close`, for example when
  it is killed, or when it calls `os.Exit` or `log.Fatal` (these skip deferred calls), the
  points still waiting in it are not sent.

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
- `opts.DisableBatching` (bool): Send each point at once instead of in batches. Batching is
  on unless set. `opts.Batch` is kept for 0.2 code and changes nothing.
- `opts.DisableCompression` (bool): Never compress batches.
- `opts.FlushInterval` (time.Duration): How long the oldest waiting point may wait before its
  batch is sent. Zero or negative means the default, 10 seconds (1 second with `Fast`); more
  than 30 seconds is clamped to 30 seconds. An interval set here wins over `Fast`.
- `opts.Fast` (bool): Use a 1 second flush interval instead of 10 seconds. It only changes the
  timer, not the batch size, and `FlushInterval` wins over it when set.
- `opts.MaxTries` (int): Tries per batch, the first included. Zero means 5; at most 20.
- `opts.BackoffBase` (time.Duration): Base of the retry backoff. Zero means 500 ms.
- `opts.OnDrop` (func(n int, total int64)): Called when the buffer is full and its oldest point
  is dropped. It must not block.
- `opts.FlushJitter` (*float64): Spread of the timed flush. Each timed flush waits the flush
  interval in use times a factor drawn from `[1 - FlushJitter, 1 + FlushJitter]`, again for
  every flush. nil means the default, 0.2 (8 s to 12 s with the 10 s default, 0.8 s to 1.2 s
  with `Fast`); a pointer to `0` turns it off (exactly the flush interval); values above 0.5
  count as 0.5. The jittered wait is not clamped to 30 seconds: a 30 second interval may wait
  up to 36 seconds. Example: `off := 0.0; ezstat.Options{FlushJitter: &off}`.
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
