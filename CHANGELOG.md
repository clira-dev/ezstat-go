# Changelog

## 0.4.3 (2026-12-12)

- No code changes since 0.4.2; version kept in step with the other EzStat SDKs.

## 0.4.2

- Test wording cleanup.

## 0.4.1

- Flush jitter: a timed flush now waits the flush interval in use (10 s by default, 1 s with
  `Options.Fast`, `Options.FlushInterval` when set) times a factor drawn uniformly from 0.8 to
  1.2, drawn again for every flush (not once per process), so clients started together no longer
  flush in lockstep. With the default interval that is 8 s to 12 s (0.8 s to 1.2 s in fast mode).
  New option `Options.FlushJitter` (`*float64`: nil means the default 0.2, a pointer to `0` turns
  it off and the wait is exactly the interval; clamped to 0..0.5). The jittered wait is not
  clamped to 30 s: a 30 s interval may wait up to 36 s. Full (1,000-point / 64 KiB) batches,
  `Flush()`, `Close()` and retries are not delayed; backoff is unchanged.
- Retry rule: 429 and 503 are retried, honouring a usable `Retry-After`. Without one they are
  retried with exponential backoff and jitter (at most 5 tries); after the last try the points
  go back to the front of the buffer with their original `t` (not failed, not lost, the batch cap
  unchanged), the client waits another capped backoff step, and they are dropped only if the
  buffer is full. An answer whose body contains "do not retry"
  (any case, first 64 KiB) is final whatever its status, even with `Retry-After`. 502, 504,
  timeouts and lost connections are retried as before.
- Adaptive batch cap: when a batch of more than 100 points gets a 429 with `Retry-After`, the
  client lowers its cap from 1,000 to 100 points for good and puts the batch's points back at
  the front of the buffer in order, with their original `t`; they are not failed or dropped.
  A 429 for 100 points or fewer is retried as before. New `Client.BatchPointsCap()`.
- New exported `DefaultFlushJitter`, `MaxFlushJitter` and `FlushWait()`.

## 0.4.0 (unreleased)

- Batching is on by default: `NewClient` and `NewClientWithOptions` batch unless
  `Options{DisableBatching: true}`. `Options.Batch` is kept and changes nothing. Go has no exit
  hook: call `defer client.Close()` in `main`.
- A batch goes out at once when the waiting points reach 1,000 points or 64 KiB of JSON, or when
  its oldest point is 10 s old (was 2 s), or on `Flush()` and on `Close()`. Requests carry at most
  1,000 points (the server takes 1,000 points or 1,000,000 bytes) and 64 KiB of JSON (was 7 KiB);
  larger sets are split. With typical points the 64 KiB cap is usually reached first.
- The flush interval is configurable per client: `Options.FlushInterval` (a `time.Duration`, 10 s
  by default), clamped to 30 s; zero or negative means the default. `Options.Fast` uses a 1 s
  flush interval instead, and an explicit `FlushInterval` wins over it. Alert delay can be up to
  the flush interval; use fast mode for alert-critical keys. Flush times are randomized by up to 20% to spread load. Points still in the buffer when the process is killed or ends without a normal exit are not sent unless flush or close was called first.
- Batches of 10 points or more are zstd-compressed (level 3, 1 MiB window); single points and
  small batches go uncompressed. A 415, or a 400 to a compressed body, sends the same batch again
  uncompressed and turns compression off for the client. `Options.DisableCompression` opts out.
  New dependency: `github.com/klauspost/compress` (zstd); the module now needs Go 1.22.
- One batch id per request (`"batch": "<sender>:<seq>"` in the body and the `X-Ez-Batch-Id`
  header) and one `ikey` per point derived from it (`BatchIkey`); every point carries the second
  it was recorded (`t`). A retry re-sends the same bytes, so a partly stored batch is not stored
  twice.
- Retries: 429, 502, 503, 504, timeouts and network errors (also after the request was written),
  with exponential backoff and jitter (`BackoffDelay`: 0.5 s base, 30 s cap, `Retry-After`
  honoured), at most 5 tries (`Options.MaxTries`). Other 4xx answers are not retried. A batch
  put back by a flush budget keeps its bytes and its tries.
- `Options.OnDrop(n, total)` and `client.Dropped()` for points dropped when the 10,000-point
  buffer is full; `Stats().Dropped` as before.

## 0.2.2 (unreleased)

- Without batching, every client keeps and reuses its connections on a transport of its own (up to 32
  idle connections, closed after 15 s idle). 0.2.1 also reused connections for sends one after
  another, through the process-wide default transport; the change is the per-client transport.
  `Options{DisableKeepAlive: true}` turns reuse off, and every point then opens a new connection.
  `Close()` now also closes the idle connections.
- A connection that breaks after the request was written is not retried: the point may already be
  stored. The call returns an error and is counted as failed.
- The error text from a refusal is redacted before it is cut to 200 characters (a key at the cut is
  no longer shown in part), and the percent-encoded forms of a key (`%20`, every reserved byte) are redacted.
- A trailing slash on a base URL ending in `/api/ez` no longer changes the endpoint (`.../api/ez/` is
  posted to `.../ez`).
- One rule for an error answer in every SDK: `status` is `"error"`, or `error` is a non-empty string
  or `true`. Keys are matched exactly (`Status`, `Error` are not errors); `{"error":0}`, `[]`, `{}`
  are not errors. Only the first 64 KiB of an answer are read.
- README: the Connections and Endpoint sections.

## 0.2.1 (unreleased)

- Single points are sent as `POST /ez` with the key in the form body, never in the URL (they were a GET
  with the key in the query string). The default base URL `.../api/ez` is swapped for `.../ez`; a
  custom base URL ending in `/api/ez` changes endpoint the same way, and any other base URL is used as given.
- An HTTP 200 whose body says `{"status":"error"}` (or has a non-empty `error`) is an error.
- Redirects are not followed (a 307 or 308 used to re-send the key-bearing body to the new location).
