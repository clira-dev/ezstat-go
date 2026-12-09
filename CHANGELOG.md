# Changelog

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
