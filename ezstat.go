// Package ezstat provides simple stat tracking for Go applications.
//
// Since 0.4.0 a client keeps points in memory and sends them together
// (batching is on by default); Options{DisableBatching: true} sends every
// Count or Value call as its own request. Go has no exit hook: call Close
// before the program exits (for example with defer in main), or points still
// waiting are not sent.
package ezstat

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	mrand "math/rand"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Version is the version of this SDK. Batch requests send it in the
// User-Agent header.
const Version = "0.4.2"

// Flush jitter: a timed flush waits the flush interval in use (10 s by
// default, 1 s with Options.Fast, Options.FlushInterval when set) times a
// factor drawn from [1-j, 1+j], j = Options.FlushJitter
// (DefaultFlushJitter when nil), drawn again for every flush, so clients
// started together do not flush in lockstep. 0 turns it off; larger values
// are capped at MaxFlushJitter. The jittered wait is not clamped to
// MaxFlushInterval: a 30 s interval may wait up to 36 s (45 s with the
// maximum jitter).
const (
	DefaultFlushJitter = 0.2
	MaxFlushJitter     = 0.5
)

// Batching limits and timings.
const (
	maxBatchPoints     = 1000             // points in one batch request (the server takes 1000)
	reducedBatchPoints = 100              // the points cap after a heavy batch got a 429 with Retry-After
	maxBatchBytes      = 64 << 10         // bytes of JSON body in one batch request (the server takes 1,000,000)
	flushInterval      = 10 * time.Second // the oldest waiting point is sent after this x U(1-j, 1+j) (flush jitter)
	fastFlushInterval  = time.Second      // the same, with Options.Fast
	maxFlushInterval   = 30 * time.Second // Options.FlushInterval is clamped to this (the jittered wait is not clamped)
	maxBufferPoints    = 10000            // points waiting; more drops the oldest
	maxTries           = 5                // attempts per batch, the first one included
	maxTriesLimit      = 20               // Options.MaxTries is capped at this
	maxJitter          = time.Second      // up to this much is added to a Retry-After wait
	backoffBase        = 500 * time.Millisecond
	backoffMax         = 30 * time.Second
	connectRetryWait   = time.Second // kept for the tests' timing knob; retries use the backoff
	compressMinPoints  = 10          // a batch of this many points or more is zstd-compressed
	zstdLevel          = 3
	maxCompressed      = 256 << 10         // a compressed body larger than this goes plain
	ikeyItemBytes      = 41                // ,"ikey":"<16 + up to 11 + 1 + up to 3>"
	tokenBytes         = 60                // ,"batch":"<32 hex>:<up to 16 digits>"
	maxRetryAfter      = 300 * time.Second // a longer Retry-After is treated as this
	keepAliveIdle      = 30 * time.Second  // an idle connection is closed after this
	pointIdleConn      = 15 * time.Second  // an idle per-point connection is closed after this (before a server's own idle limit)
	pointMaxIdle       = 32                // idle per-point connections kept for the host
	senderIdleExit     = 30 * time.Second  // the flusher ends when nothing has been queued for this long
	maxAnswerBytes     = 64 << 10          // the part of an answer that is read
	maxStatNameLength  = 128
	maxAbsNumber       = 1e15
	maxAbsCount        = 1000000000000000 // 1e15 as an integer
	batchSuffix        = "]}"
	userAgent          = "ezstat-go/" + Version
	// serverTrimSet is the whitespace the server's trim removes from both
	// ends of a stat name. Only these characters.
	serverTrimSet = "\t\n\v\f\r \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
)

// ErrClosed is returned when a point is recorded after Close.
var ErrClosed = errors.New("ezstat: client is closed")

// ErrInvalidPoint is returned, together with the reason, when batching
// refuses a point instead of queueing it.
var ErrInvalidPoint = errors.New("ezstat: point not queued")

// Client is an EzStat client for tracking stats.
type Client struct {
	apiKey  string
	timeout time.Duration
	baseURL string
	client  *http.Client

	counts *counters
	batch  *batcher // nil unless batching is on
}

// Options configures a client made with NewClientWithOptions. The zero
// value gives the same client as NewClient.
type Options struct {
	// Batch is kept for 0.2 code: batching is on by default since 0.4.0, so
	// it changes nothing. Use DisableBatching to turn batching off.
	Batch bool
	// DisableBatching sends every Count or Value call as its own request,
	// as 0.2 did by default.
	DisableBatching bool
	// DisableCompression never compresses batches. By default a batch of 10
	// points or more is zstd-compressed (level 3).
	DisableCompression bool
	// FlushInterval is how long the oldest waiting point may wait before its
	// batch is sent. Zero or negative means the default, 10 seconds (or
	// 1 second with Fast); more than 30 seconds is clamped to 30 seconds.
	// An interval set here wins over Fast.
	FlushInterval time.Duration
	// Fast sends batches sooner: a 1 second flush interval instead of 10.
	// FlushInterval, when set, wins over it. It only changes the timer, not
	// the batch size.
	Fast bool
	// MaxTries is the number of tries per batch, the first included. Zero
	// means the default, 5; at most 20.
	MaxTries int
	// BackoffBase is the base of the exponential retry backoff. Zero means
	// the default, 500 ms.
	BackoffBase time.Duration
	// OnDrop, when set, is called when the buffer is full and its oldest
	// point is dropped: n dropped now, total dropped so far. It runs on the
	// goroutine that recorded the point and must not block.
	OnDrop func(n int, total int64)
	// FlushJitter spreads the timed flush: each timed flush waits the flush
	// interval in use times a factor drawn from [1-FlushJitter,
	// 1+FlushJitter], drawn again for every flush. nil means the default,
	// 0.2 (8 s to 12 s with the 10 s default, 0.8 s to 1.2 s with Fast); a
	// pointer to 0 turns it off (exactly the interval); values are clamped to
	// 0..0.5, and NaN or an infinity means the default. The jittered wait is
	// not clamped to 30 s: a 30 s interval may wait up to 36 s. A full batch
	// never waits for it.
	FlushJitter *float64
	// Timeout is the request timeout. Zero means the default, 5 seconds.
	Timeout time.Duration
	// BaseURL is where points are sent. Empty means the default.
	BaseURL string
	// Logger, when set, gets one line for each point batching refuses and
	// each batch it could not send. The API key never appears in these lines.
	Logger *log.Logger
	// DisableKeepAlive turns off connection reuse for single points (without
	// batching): every Count or Value then opens a new connection. Off unless
	// set, so a client reuses its connections by default. (0.2.1 also reused
	// connections, through the process-wide default transport; 0.2.2 gives
	// each client its own transport, with a 15 s idle limit and up to 32 idle
	// connections, and Close() closes them.)
	DisableKeepAlive bool
}

// Stats counts points by outcome since the client was created.
type Stats struct {
	// Sent is the number of points the server accepted.
	Sent int64
	// Failed is the number of points that were refused, could not be
	// sent, or got no answer.
	Failed int64
	// Dropped is the number of points dropped because the batch buffer
	// was full. It stays zero without batching.
	Dropped int64
}

// NewClient creates a new EzStat client with batching on (see Options).
// Call Close before the program exits.
func NewClient(apiKey string) *Client {
	return NewClientWithOptions(apiKey, Options{})
}

func newClient(apiKey string) *Client {
	return &Client{
		apiKey:  apiKey,
		timeout: 5 * time.Second,
		baseURL: "https://api.ezstat.dev/api/ez",
		client: &http.Client{
			Timeout:   5 * time.Second,
			Transport: newPointTransport(),
			// A redirect is not followed: on a 307 or 308 Go would re-send the
			// POST, with the key in its body, to the new location, and on a 301
			// or 302 it would ask the new location with a GET. Either way the
			// answer is not EzStat's verdict. A 3xx answer counts as a failure.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		counts: &counters{},
	}
}

// newPointTransport is the transport of one client's single-point sends. It
// is the client's own, not http.DefaultTransport: it keeps up to pointMaxIdle
// idle connections for the host (the default keeps two, which a program that
// records points from many goroutines outruns), and it closes an idle one
// after pointIdleConn, before a server's own idle limit, so a connection the
// server has closed is rarely picked. A connection that fails anyway is not
// retried by the client once the request was written: the point may already be
// stored (see the README).
func newPointTransport() *http.Transport {
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          pointMaxIdle,
		MaxIdleConnsPerHost:   pointMaxIdle,
		IdleConnTimeout:       pointIdleConn,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// resolveFlushInterval is the flush interval a client uses: the given one
// when it is set, else 1 second with Fast, else the default 10 seconds. A
// set interval wins over Fast. Zero or negative is not set, so it falls back
// to the default (or to fast mode); more than 30 seconds is clamped to 30.
func resolveFlushInterval(d time.Duration, fast bool) time.Duration {
	// Zero is Go's "not set" (the zero Options equals NewClient), so Fast still applies.
	// A negative value is given but invalid: like the other SDKs it uses the 10 s default,
	// even with Fast.
	if d < 0 {
		return flushInterval
	}
	if d == 0 {
		if fast {
			return fastFlushInterval
		}
		return flushInterval
	}
	if d > maxFlushInterval {
		return maxFlushInterval
	}
	return d
}

// NewClientWithOptions creates a new EzStat client with options. With the
// zero Options it is the same as NewClient.
func NewClientWithOptions(apiKey string, opts Options) *Client {
	c := newClient(apiKey)
	if opts.DisableKeepAlive {
		c.client.Transport.(*http.Transport).DisableKeepAlives = true
	}
	if opts.Timeout > 0 {
		c.SetTimeout(opts.Timeout)
	}
	if opts.BaseURL != "" {
		c.baseURL = opts.BaseURL
	}
	if !opts.DisableBatching {
		c.batch = newBatcher(apiKey, c.baseURL, c.timeout, opts.Logger, c.counts)
		c.batch.compress = !opts.DisableCompression
		c.batch.flushInterval = resolveFlushInterval(opts.FlushInterval, opts.Fast)
		if opts.MaxTries > 0 {
			c.batch.maxTries = opts.MaxTries
			if c.batch.maxTries > maxTriesLimit {
				c.batch.maxTries = maxTriesLimit
			}
		}
		if opts.BackoffBase > 0 {
			c.batch.backoffBase = opts.BackoffBase
		}
		c.batch.onDrop = opts.OnDrop
		if opts.FlushJitter != nil {
			c.batch.flushJitter = clampFlushJitter(*opts.FlushJitter)
		}
	}
	return c
}

// SetTimeout configures the request timeout.
func (c *Client) SetTimeout(timeout time.Duration) {
	c.timeout = timeout
	c.client.Timeout = timeout
	if c.batch != nil {
		c.batch.setTimeout(timeout)
	}
}

// Count increments a stat by a count (default: 1).
func (c *Client) Count(stat string, count int) error {
	if c.batch != nil {
		return c.batch.addCount(stat, count)
	}
	return c.counts.record(c.send(stat, &count, nil))
}

// Value records a value for a stat.
func (c *Client) Value(stat string, value float64) error {
	if c.batch != nil {
		return c.batch.addValue(stat, value)
	}
	return c.counts.record(c.send(stat, nil, &value))
}

// send sends one stat to the EzStat API: a POST with the key and the point in
// the form-encoded body (the StatHat-compatible /ez form that the JavaScript
// SDK uses), never in the URL. A refusal can arrive as HTTP 200 with a body
// whose "status" is "error", so the body is read; the error then carries the
// server's message, with the API key redacted.
func (c *Client) send(stat string, count *int, value *float64) error {
	form := url.Values{}
	form.Set("ezkey", c.apiKey)
	form.Set("stat", stat)

	if count != nil {
		form.Set("count", fmt.Sprintf("%d", *count))
	}
	if value != nil {
		form.Set("value", fmt.Sprintf("%f", *value))
	}

	req, err := http.NewRequest(http.MethodPost, singleURL(c.baseURL), strings.NewReader(form.Encode()))
	if err != nil {
		return withoutKey(err, c.apiKey)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)

	resp, err := c.client.Do(req)
	if err != nil {
		return withoutKey(err, c.apiKey)
	}
	defer resp.Body.Close()

	answer, readErr := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return answerError(fmt.Sprintf("ezstat: unexpected status code %d", resp.StatusCode), answer, c.apiKey)
	}
	if readErr == nil && (isErrorAnswer(answer) || hasErrorField(answer)) {
		return answerError(fmt.Sprintf("ezstat: error answer with status code %d", resp.StatusCode), answer, c.apiKey)
	}
	return nil
}

// singleURL is the per-point endpoint for a base URL. The default base URL
// is the batch endpoint (.../api/ez); a point goes to .../ez, as in the
// JavaScript SDK; a trailing slash on it is ignored for that match
// (".../api/ez/" is the same endpoint). Any other base URL is used as given.
func singleURL(base string) string {
	trimmed := strings.TrimRight(base, "/")
	if strings.HasSuffix(trimmed, "/api/ez") {
		return strings.TrimSuffix(trimmed, "/api/ez") + "/ez"
	}
	return base
}

// answerError builds an error from a refusal: the prefix, then the server's
// message (its "msg", or "error" from the v1 API) when the body has one. The
// API key is redacted from the result.
func answerError(prefix string, body []byte, apiKey string) error {
	var answer struct {
		Msg   json.RawMessage `json:"msg"`
		Error json.RawMessage `json:"error"`
	}
	text := ""
	if json.Unmarshal(body, &answer) == nil {
		for _, raw := range []json.RawMessage{answer.Msg, answer.Error} {
			if len(raw) == 0 || string(raw) == "null" {
				continue
			}
			var str string
			if json.Unmarshal(raw, &str) == nil {
				text = str
			} else {
				text = string(raw)
			}
			break
		}
	}
	// Redact first, then cut: a key that straddles the cut is never shown in part.
	text = redactKey(text, apiKey)
	if len(text) > 200 {
		text = text[:200]
	}
	if text != "" {
		prefix += ": " + text
	}
	return errors.New(redactKey(prefix, apiKey))
}

// withoutKey takes the API key out of an error from the per-point request.
// The key is in the request body, not the URL, but a custom transport or a
// proxy can still quote what it was given, so the error is scrubbed. The error keeps its type, so errors.As still finds the
// *url.Error, its cause and its Timeout method.
func withoutKey(err error, apiKey string) error {
	if ue, ok := err.(*url.Error); ok {
		copied := *ue
		copied.URL = redactKey(ue.URL, apiKey)
		err = &copied
	}
	if msg := err.Error(); redactKey(msg, apiKey) != msg {
		// The key is somewhere else in the message: keep only the text.
		return errors.New(redactKey(msg, apiKey))
	}
	return err
}

// CountAsync increments a stat by a count asynchronously (fire-and-forget).
// With batching on it queues the point, which never blocks on the network.
func (c *Client) CountAsync(stat string, count int) {
	if c.batch != nil {
		_ = c.Count(stat, count)
		return
	}
	go func() {
		_ = c.Count(stat, count)
	}()
}

// ValueAsync records a value for a stat asynchronously (fire-and-forget).
// With batching on it queues the point, which never blocks on the network.
func (c *Client) ValueAsync(stat string, value float64) {
	if c.batch != nil {
		_ = c.Value(stat, value)
		return
	}
	go func() {
		_ = c.Value(stat, value)
	}()
}

// Flush sends the points queued so far and waits for the answers. It
// returns an error if some of the points it sent were not accepted; Stats
// counts every outcome. Without batching it does nothing.
func (c *Client) Flush() error {
	if c.batch == nil {
		return nil
	}
	return c.batch.flush()
}

// Close sends the points still queued, spending at most the request timeout
// on it, and stops batching. Points it could not send in that time are
// counted as failed, and Close returns an error if some of the points still
// queued were not sent. Go has no exit hook, so call Close before the
// program exits (for example with defer in main). Points recorded after
// Close are refused. Close is safe to call more than once. It also closes the
// idle connections of the single-point sends; the client can still be used
// afterwards and opens a new connection when it needs one (without batching,
// Close does only that).
func (c *Client) Close() error {
	defer c.client.CloseIdleConnections()
	if c.batch == nil {
		return nil
	}
	return c.batch.close()
}

// String is what fmt prints for a client: its settings and counters, never
// its API key, its batch prefix or the points waiting in it.
func (c *Client) String() string {
	var stats Stats
	if c.counts != nil {
		stats = c.counts.get()
	}
	return fmt.Sprintf("ezstat.Client{timeout: %s, batch: %t, sent: %d, failed: %d, dropped: %d}",
		c.timeout, c.batch != nil, stats.Sent, stats.Failed, stats.Dropped)
}

// GoString is what %#v prints: the same line, without the key.
func (c *Client) GoString() string { return c.String() }

// Stats returns how many points were sent, failed and dropped so far.
func (c *Client) Stats() Stats {
	return c.counts.get()
}

// BatchPointsCap returns the most points the client puts in one batch: 1,000,
// or 100 once the server answered a heavier batch with 429 and Retry-After.
// Without batching it is 0.
func (c *Client) BatchPointsCap() int {
	if c.batch == nil {
		return 0
	}
	c.batch.mu.Lock()
	defer c.batch.mu.Unlock()
	return c.batch.pointsCap
}

// Dropped returns how many points were dropped because the buffer was full.
func (c *Client) Dropped() int64 {
	return c.counts.get().Dropped
}

// DroppedLogLines returns how many of the client's log lines were dropped
// because the logger was busy with other EzStat lines for longer than 2
// seconds. The points they were about are still counted in Stats. Without
// batching, or without a logger, it is 0.
func (c *Client) DroppedLogLines() int64 {
	if c.batch == nil {
		return 0
	}
	return atomic.LoadInt64(&c.batch.droppedLogLines)
}

// counters holds the Stats of a client.
type counters struct {
	mu sync.Mutex
	s  Stats
}

func (k *counters) add(sent, failed, dropped int64) {
	k.mu.Lock()
	k.s.Sent += sent
	k.s.Failed += failed
	k.s.Dropped += dropped
	k.mu.Unlock()
}

func (k *counters) get() Stats {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.s
}

// record counts one point sent without batching and passes err through.
func (k *counters) record(err error) error {
	if err == nil {
		k.add(1, 0, 0)
	} else {
		k.add(0, 1, 0)
	}
	return err
}

// item is one encoded point waiting to be sent.
type item struct {
	data []byte    // {"stat":…,"count":…,"t":… (the ikey and "}" are added when taken)
	at   time.Time // when it was queued
	seq  uint64    // order of queueing, from 1
}

// queue is a first-in, first-out list of items.
type queue struct {
	items []item
	head  int
}

func (q *queue) len() int { return len(q.items) - q.head }

func (q *queue) at(i int) *item { return &q.items[q.head+i] }

func (q *queue) push(it item) { q.items = append(q.items, it) }

// pushFront puts items back at the front, in their order.
func (q *queue) pushFront(items []item) {
	if len(items) == 0 {
		return
	}
	rest := q.items[q.head:]
	out := make([]item, 0, len(items)+len(rest))
	out = append(out, items...)
	out = append(out, rest...)
	q.items = out
	q.head = 0
}

func (q *queue) popFront() item {
	it := q.items[q.head]
	q.items[q.head] = item{}
	q.head++
	switch {
	case q.head == len(q.items):
		q.items = q.items[:0]
		q.head = 0
	case q.head >= 1024 && 2*q.head >= len(q.items):
		n := copy(q.items, q.items[q.head:])
		for i := n; i < len(q.items); i++ {
			q.items[i] = item{}
		}
		q.items = q.items[:n]
		q.head = 0
	}
	return it
}

// Outcome classes of one batch request.
const (
	accepted        = iota // stored
	retryable              // 502, 504, 429, 503, a timeout or a network error: sent again, same bytes
	encodingRefused        // 415, or 400 to a zstd body: sent again uncompressed
	failed                 // refused: never sent again
)

type outcome struct {
	class         int
	status        int
	retryAfter    time.Duration
	hasRetryAfter bool
	detail        string
}

// noRetryMark is the text that makes an answer final, whatever its status.
const noRetryMark = "do not retry"

// answerSaysNoRetry reports whether the first 64 KiB of an answer body holds
// "do not retry", in any case.
func answerSaysNoRetry(body []byte) bool {
	if len(body) > 64<<10 {
		body = body[:64<<10]
	}
	return bytes.Contains(bytes.ToLower(body), []byte(noRetryMark))
}

// pending is one batch taken from the queue. It keeps its bytes, token and
// ikeys until it is accepted or counted failed, so every try is the same
// batch to the server.
type pending struct {
	body  []byte
	zbody []byte // the zstd body, once made; nil when it goes plain
	zdone bool
	n     int
	token string
	tries int
	items []item // the points of the batch, to put back when it is split
}

var (
	zstdOnce sync.Once
	zstdEnc  *zstd.Encoder
)

// zstdEncode compresses at level 3 with a 1 MiB window (the server refuses a
// frame that declares more than 2 MiB). nil when compression is unavailable.
func zstdEncode(src []byte) []byte {
	zstdOnce.Do(func() {
		enc, err := zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(zstdLevel)),
			zstd.WithEncoderConcurrency(1),
			zstd.WithWindowSize(1<<20))
		if err == nil {
			zstdEnc = enc
		}
	})
	if zstdEnc == nil {
		return nil
	}
	return zstdEnc.EncodeAll(src, make([]byte, 0, len(src)/2+64))
}

// BatchIkey is the ikey of point index of batch seq from a sender's
// 16-character prefix: the prefix, seq in base 36, "-", index. It is 1 to 32
// characters of [A-Za-z0-9_-], as the server requires.
func BatchIkey(prefix string, seq uint64, index int) string {
	return prefix + strconv.FormatUint(seq, 36) + "-" + strconv.Itoa(index)
}

// BackoffDelay is the wait before retry number tries (1 is the first retry):
// base doubled per try, capped at 30 s, with jitter between half and all of
// the step. r is a number in [0, 1).
func BackoffDelay(tries int, r float64, base time.Duration) time.Duration {
	if tries < 1 {
		tries = 1
	}
	step := float64(backoffMax)
	if tries < 40 {
		if s := float64(base) * math.Pow(2, float64(tries)); s < step {
			step = s
		}
	}
	return time.Duration(step/2 + r*step/2)
}

// FlushWait is the wait of one timed flush: interval times a factor drawn
// uniformly from [1-jitter, 1+jitter], with r a number in [0, 1) (values
// outside are clamped). jitter is clamped to 0..MaxFlushJitter; NaN or an
// infinity means DefaultFlushJitter. A jitter of 0 gives the interval itself.
func FlushWait(interval time.Duration, jitter float64, r float64) time.Duration {
	j := clampFlushJitter(jitter)
	if j == 0 {
		return interval
	}
	if math.IsNaN(r) {
		r = 0.5
	}
	if r < 0 {
		r = 0
	} else if r > 1 {
		r = 1
	}
	return time.Duration(float64(interval) * (1 + j*(2*r-1)))
}

// clampFlushJitter is the FlushJitter option as used.
func clampFlushJitter(j float64) float64 {
	switch {
	case math.IsNaN(j) || math.IsInf(j, 0):
		return DefaultFlushJitter
	case j < 0:
		return 0
	case j > MaxFlushJitter:
		return MaxFlushJitter
	}
	return j
}

// newFlushRand is a per-client source for the flush jitter, seeded from
// crypto/rand so clients started together draw differently.
func newFlushRand() func() float64 {
	seed := time.Now().UnixNano() ^ int64(os.Getpid())<<20
	var s [8]byte
	if _, err := rand.Read(s[:]); err == nil {
		seed = 0
		for _, c := range s {
			seed = seed<<8 | int64(c)
		}
	}
	return mrand.New(mrand.NewSource(seed)).Float64
}

func itemSize(it *item) int { return len(it.data) + ikeyItemBytes + 1 }

// batcher queues points and sends them in batches over one kept-alive
// connection.
type batcher struct {
	apiKey  string
	baseURL string
	logger  *log.Logger
	counts  *counters
	prefix  []byte // {"ezkey":"…"

	sender      string // 32 hex: this client's batch sender id
	ikeyPrefix  string // 16 characters derived from the sender id
	batchSeq    uint64 // seq of the last batch taken
	carry       *pending
	compress    bool
	maxTries    int
	backoffBase time.Duration
	onDrop      func(n int, total int64)

	// Timings, set in newBatcher. Tests may change them before the first
	// point is queued.
	flushInterval time.Duration
	maxBatchBytes int
	pointsCap     int            // points in one batch; 100 after a heavy batch got a 429 with Retry-After
	flushJitter   float64        // 0..MaxFlushJitter
	flushRand     func() float64 // the jitter's source, used under mu only
	nextWait      time.Duration  // the drawn wait of the next timed flush; 0: draw when needed
	connectWait   time.Duration
	maxJitter     time.Duration
	dial          func(ctx context.Context, network, addr string) (net.Conn, error)

	mu            sync.Mutex
	closeDone     chan struct{} // closed when Close has finished
	closeErr      error         // what Close returned, read after closeDone
	q             queue
	qBytes        int    // sum of itemSize over q
	seq           uint64 // seq of the last queued point
	notBefore     time.Time
	timeout       time.Duration
	started       bool
	idleExit      time.Duration // the flusher ends after this long with nothing queued
	closed        bool
	closeDeadline time.Time
	inFlight      context.CancelFunc // ends the request under way, when there is one
	rng           *mrand.Rand

	wake chan struct{} // something new to look at
	stop chan struct{} // closed by close
	done chan struct{} // closed when the flusher returns

	sendMu          sync.Mutex    // one batch on the wire at a time, in queue order
	closedLogged    int32         // atomic: set once the closed-client refusal was logged
	logSem          chan struct{} // shared by clients that use the same *log.Logger
	logSemReleased  int32         // atomic: set once this client has left the registry
	droppedLogLines int64         // atomic: SDK log lines dropped after reentryWait
	transport       *http.Transport
	http            *http.Client
}

func newBatcher(apiKey, baseURL string, timeout time.Duration, logger *log.Logger, counts *counters) *batcher {
	key, _ := json.Marshal(apiKey)
	b := &batcher{
		apiKey:        apiKey,
		baseURL:       baseURL,
		logger:        logger,
		logSem:        loggerSem(logger),
		counts:        counts,
		prefix:        []byte(`{"ezkey":` + string(key)),
		compress:      true,
		maxTries:      maxTries,
		backoffBase:   backoffBase,
		flushInterval: flushInterval,
		maxBatchBytes: maxBatchBytes,
		pointsCap:     maxBatchPoints,
		flushJitter:   DefaultFlushJitter,
		flushRand:     newFlushRand(),
		connectWait:   connectRetryWait,
		maxJitter:     maxJitter,
		dial:          nil, // set below to b.dialContext
		timeout:       timeout,
		idleExit:      senderIdleExit,
		rng:           mrand.New(mrand.NewSource(time.Now().UnixNano())),
		wake:          make(chan struct{}, 1),
		stop:          make(chan struct{}),
		done:          make(chan struct{}),
		closeDone:     make(chan struct{}),
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		binaryFill(id[:], b.rng)
	}
	b.sender = hex.EncodeToString(id[:])
	b.ikeyPrefix = base64.RawURLEncoding.EncodeToString(id[:12]) // 16 characters
	b.dial = b.dialContext
	b.transport = &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return b.dial(ctx, network, addr)
		},
		MaxIdleConns:        1,
		MaxIdleConnsPerHost: 1,
		MaxConnsPerHost:     1,
		IdleConnTimeout:     keepAliveIdle,
	}
	b.http = &http.Client{
		Transport: b.transport,
		// A redirect is not followed: it would turn the POST into a GET
		// without the batch. A 3xx answer counts as a failure.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return b
}

// dialContext opens one connection. The dial never waits longer than the
// request timeout (5 seconds when there is none), so a host that never
// answers cannot hang a request or Close for ever.
func (b *batcher) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	b.mu.Lock()
	timeout := b.timeout
	b.mu.Unlock()
	d := net.Dialer{KeepAlive: 30 * time.Second, Timeout: closeBudget(timeout)}
	return d.DialContext(ctx, network, addr)
}

func (b *batcher) setTimeout(timeout time.Duration) {
	b.mu.Lock()
	b.timeout = timeout
	b.mu.Unlock()
}

// setSenderIdleExit shortens how long the flusher waits with nothing queued before it
// ends. Only the tests use it.
func (b *batcher) setSenderIdleExit(d time.Duration) {
	b.mu.Lock()
	b.idleExit = d
	b.mu.Unlock()
}

func (b *batcher) addCount(stat string, count int) error {
	n := int64(count)
	if n > maxAbsCount || n < -maxAbsCount {
		return b.refuse("count is larger than 1e15")
	}
	return b.addPoint(stat, `,"count":`, strconv.AppendInt(nil, n, 10))
}

func (b *batcher) addValue(stat string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) || math.Abs(value) > maxAbsNumber {
		return b.refuse("value is not a finite number up to 1e15")
	}
	num, err := json.Marshal(value)
	if err != nil {
		return b.refuse("value is not a finite number up to 1e15")
	}
	return b.addPoint(stat, `,"value":`, num)
}

// addPoint checks a point, encodes it and queues it. The server stores a
// batch whole or not at all, so a point it would refuse is refused here,
// where it cannot hold back the points around it.
func (b *batcher) addPoint(stat, field string, num []byte) error {
	if !validStatName(stat) {
		return b.refuse("stat name is not valid")
	}
	name, err := json.Marshal(stat)
	if err != nil {
		return b.refuse("stat name is not valid")
	}
	// The point carries the second it was recorded, so a retry stores the same
	// (time, ikey) and the server's ikey dedupe drops the copy.
	data := make([]byte, 0, len(name)+len(field)+len(num)+24)
	data = append(data, `{"stat":`...)
	data = append(data, name...)
	data = append(data, field...)
	data = append(data, num...)
	data = append(data, `,"t":`...)
	data = strconv.AppendInt(data, time.Now().Unix(), 10)
	if b.prefixLen()+len(data)+ikeyItemBytes+1+len(batchSuffix) > b.maxBatchBytes {
		return b.refuse("point is too large for one batch")
	}
	return b.add(data)
}

func (b *batcher) refuse(why string) error {
	b.counts.add(0, 1, 0)
	b.logf("ezstat: point not queued: %s", why)
	return fmt.Errorf("%w: %s", ErrInvalidPoint, why)
}

func (b *batcher) add(data []byte) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		b.counts.add(0, 1, 0)
		// One line per client. A logger that records points on this client from
		// inside its own writer gets a refusal for every line it writes; logging
		// each of them would make it call the logger from inside the logger.
		// Every refused point is still counted failed.
		if atomic.CompareAndSwapInt32(&b.closedLogged, 0, 1) {
			b.logf("ezstat: point not queued: the client is closed")
		}
		return ErrClosed
	}
	dropped := 0
	if b.pendingLocked() >= maxBufferPoints && b.q.len() > 0 {
		old := b.q.popFront()
		b.qBytes -= itemSize(&old)
		b.counts.add(0, 0, 1)
		dropped++
	}
	wasEmpty := b.q.len() == 0
	b.seq++
	it := item{data: data, at: time.Now(), seq: b.seq}
	b.q.push(it)
	b.qBytes += itemSize(&it)
	ready := b.readyLocked()
	if !b.started {
		b.started = true
		b.done = make(chan struct{})
		go b.run(b.done)
	}
	onDrop := b.onDrop
	b.mu.Unlock()
	if dropped > 0 && onDrop != nil {
		func() {
			defer func() { _ = recover() }() // a callback never breaks recording
			onDrop(dropped, b.counts.get().Dropped)
		}()
	}
	if wasEmpty || ready {
		select {
		case b.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

// prefixLen is the bytes a body holds besides its points, at most.
func (b *batcher) prefixLen() int { return len(b.prefix) + tokenBytes + 9 }

// pendingLocked is the points not sent yet: the queue and a carried batch.
func (b *batcher) pendingLocked() int {
	n := b.q.len()
	if b.carry != nil {
		n += b.carry.n
	}
	return n
}

// readyLocked reports whether the queue holds at least one full batch: 1,000
// points, or a JSON body over 64 KiB.
func (b *batcher) readyLocked() bool {
	if b.carry != nil {
		return true
	}
	n := b.q.len()
	if n >= b.pointsCap {
		return true
	}
	return n > 0 && b.prefixLen()+b.qBytes+(n-1)+len(batchSuffix) > b.maxBatchBytes
}

// takeLocked returns the next batch: a carried one first (it goes again byte
// for byte: same token, same ikeys), else a new one from the front of the
// queue, of at most maxBatchPoints points and maxBatchBytes of body. When
// limited, only points with seq <= upTo count. nil when there is none.
func (b *batcher) takeLocked(limited bool, upTo uint64) *pending {
	if b.carry != nil {
		p := b.carry
		b.carry = nil
		return p
	}
	size := b.prefixLen() + len(batchSuffix)
	n := 0
	for n < b.q.len() && n < b.pointsCap {
		it := b.q.at(n)
		if limited && it.seq > upTo {
			break
		}
		add := itemSize(it)
		if n > 0 {
			add++
		}
		if n > 0 && size+add > b.maxBatchBytes {
			break
		}
		size += add
		n++
	}
	if n == 0 {
		return nil
	}
	seq := b.batchSeq + 1
	token := b.sender + ":" + strconv.FormatUint(seq, 10)
	body := make([]byte, 0, size)
	body = append(body, b.prefix...)
	body = append(body, `,"batch":"`...)
	body = append(body, token...)
	body = append(body, `","data":[`...)
	items := make([]item, 0, n)
	for i := 0; i < n; i++ {
		if i > 0 {
			body = append(body, ',')
		}
		it := b.q.popFront()
		b.qBytes -= itemSize(&it)
		items = append(items, it)
		body = append(body, it.data...)
		body = append(body, `,"ikey":"`...)
		body = append(body, BatchIkey(b.ikeyPrefix, seq, i)...)
		body = append(body, `"}`...)
	}
	body = append(body, batchSuffix...)
	b.batchSeq = seq
	b.nextWait = 0 // the next timed flush draws its own wait
	return &pending{body: body, n: n, token: token, items: items}
}

// flushWaitLocked is the drawn wait of the next timed flush: the flush
// interval in use times a factor drawn from [1-flushJitter, 1+flushJitter],
// drawn when first needed after the last batch was taken (so again for every
// flush) and kept until the next batch is taken. The caller holds b.mu; it
// counts from the moment the oldest waiting point was queued (see run).
func (b *batcher) flushWaitLocked() time.Duration {
	if b.nextWait <= 0 {
		r := 0.5
		if b.flushRand != nil {
			r = b.flushRand()
		}
		b.nextWait = FlushWait(b.flushInterval, b.flushJitter, r)
	}
	return b.nextWait
}

// restoreLocked keeps a batch whole, to be sent first: same bytes, same
// token, same ikeys, and its tries so far. The caller holds b.mu.
func (b *batcher) restoreLocked(p *pending) {
	if p != nil {
		b.carry = p
	}
}

// closeBudget is how long Flush and Close may spend: the request timeout, or
// 5 seconds when it is 0 or less.
func closeBudget(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return 5 * time.Second
	}
	return timeout
}

// lockSendUntil takes the send lock without waiting past budget. False when
// the lock was not free in time: the caller sends nothing.
func (b *batcher) lockSendUntil(budget time.Time) bool {
	for {
		if b.sendMu.TryLock() {
			return true
		}
		if !time.Now().Before(budget) {
			return false
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// run is the flusher. It sends a batch as soon as one is full, or when the
// oldest waiting point has waited the drawn flush wait (the flush interval in
// use, spread by the flush jitter).
func (b *batcher) run(done chan struct{}) {
	defer close(done)
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		wait := time.Duration(-1) // nothing queued: wait for a point
		if b.pendingLocked() > 0 {
			wait = 0
			if !b.readyLocked() {
				if w := b.flushWaitLocked() - time.Since(b.q.at(0).at); w > 0 {
					wait = w
				}
			}
		}
		idle := b.idleExit
		b.mu.Unlock()
		switch {
		case wait < 0:
			// Nothing queued: wake for the next point, or end this goroutine when
			// nothing has been queued for idleExit. add starts a new one.
			if idle <= 0 {
				idle = senderIdleExit
			}
			t := time.NewTimer(idle)
			select {
			case <-b.wake:
				t.Stop()
			case <-b.stop:
				t.Stop()
			case <-t.C:
				b.mu.Lock()
				gone := b.pendingLocked() == 0 && !b.closed
				if gone {
					b.started = false
				}
				b.mu.Unlock()
				if gone {
					return
				}
			}
		case wait > 0:
			t := time.NewTimer(wait)
			select {
			case <-b.wake:
			case <-b.stop:
			case <-t.C:
			}
			t.Stop()
		default:
			b.sendNext()
		}
	}
}

// sendNext sends the batch at the front of the queue, if there is one.
func (b *batcher) sendNext() {
	b.sendMu.Lock()
	defer b.sendMu.Unlock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	p := b.takeLocked(false, 0)
	b.mu.Unlock()
	if p != nil {
		b.deliver(p, time.Time{}, false)
	}
}

// flush sends the points queued so far, spending at most the request timeout
// on it. It does not wait for the send lock or for a Retry-After past that,
// and a batch it could not start stays queued at the front.
func (b *batcher) flush() error {
	b.mu.Lock()
	closed, upTo, timeout := b.closed, b.seq, b.timeout
	b.mu.Unlock()
	if closed {
		// Close is under way or done: wait for it and report what it reported.
		<-b.closeDone
		b.mu.Lock()
		err := b.closeErr
		b.mu.Unlock()
		return err
	}
	if upTo == 0 {
		return nil
	}
	budget := time.Now().Add(closeBudget(timeout))
	if !b.lockSendUntil(budget) {
		return nil // the sender holds the lock: the points stay queued for it
	}
	defer b.sendMu.Unlock()
	var lost int
	for {
		if !time.Now().Before(budget) {
			break // out of time: what is left stays queued
		}
		b.mu.Lock()
		if b.closed {
			// Close is waiting for sendMu and sends the rest.
			b.mu.Unlock()
			break
		}
		p := b.takeLocked(true, upTo)
		b.mu.Unlock()
		if p == nil {
			break
		}
		ok, started := b.deliver(p, budget, true)
		if !started {
			b.mu.Lock()
			b.restoreLocked(p) // kept whole: same bytes and tries next time
			b.mu.Unlock()
			break
		}
		if !ok {
			lost += p.n
		}
	}
	if lost > 0 {
		return fmt.Errorf("ezstat: %s not sent", points(lost))
	}
	return nil
}

func (b *batcher) close() error {
	b.mu.Lock()
	if b.closed {
		// A second or concurrent Close waits for the first and reports what
		// it reported: the points it was sending are not left uncounted.
		done := b.closeDone
		b.mu.Unlock()
		<-done
		b.mu.Lock()
		err := b.closeErr
		b.mu.Unlock()
		return err
	}
	b.closed = true
	b.closeDeadline = time.Now().Add(closeBudget(b.timeout))
	deadline := b.closeDeadline
	started := b.started
	done := b.done
	inFlight := b.inFlight
	close(b.stop)
	b.mu.Unlock()
	if inFlight != nil {
		// A request already under way may have no timeout of its own (the client's
		// timeout is 0): end it at the close deadline, so Close keeps its budget.
		time.AfterFunc(time.Until(deadline), inFlight)
	}
	if started {
		select {
		case <-done:
		case <-time.After(time.Until(deadline) + time.Second):
			// The flusher did not return in time: nothing more goes out from here.
		}
	}
	var lost int
	if !b.lockSendUntil(deadline) {
		// The flusher still holds the send lock: what is queued is counted, and
		// Close returns within its budget.
		b.mu.Lock()
		n := b.pendingLocked()
		for b.q.len() > 0 {
			b.q.popFront()
		}
		b.qBytes = 0
		b.carry = nil
		b.mu.Unlock()
		if n > 0 {
			b.fail(n, "the client closed before it could be sent")
			lost += n
		}
	} else {
		defer b.sendMu.Unlock()
		for {
			b.mu.Lock()
			if !time.Now().Before(deadline) {
				// Out of time: what is left is not sent.
				n := b.pendingLocked()
				for b.q.len() > 0 {
					b.q.popFront()
				}
				b.qBytes = 0
				b.carry = nil
				b.mu.Unlock()
				if n > 0 {
					b.fail(n, "the client closed before it could be sent")
					lost += n
				}
				break
			}
			p := b.takeLocked(false, 0)
			b.mu.Unlock()
			if p == nil {
				break
			}
			if ok, _ := b.deliver(p, deadline, false); !ok {
				lost += p.n
			}
		}
	}
	b.transport.CloseIdleConnections()
	var err error
	if lost > 0 {
		err = fmt.Errorf("ezstat: %s not sent before close", points(lost))
		if b.logger == nil {
			// No logger: one line on standard error with the count only.
			verb := "were"
			if lost == 1 {
				verb = "was"
			}
			fmt.Fprintf(os.Stderr, "ezstat: %s %s not sent before the client closed\n", points(lost), verb)
		}
	}
	b.mu.Lock()
	b.closeErr = err
	b.mu.Unlock()
	// The last open client of this logger lets the registry forget it.
	if atomic.CompareAndSwapInt32(&b.logSemReleased, 0, 1) {
		releaseLoggerSem(b.logger, b.logSem)
	}
	close(b.closeDone)
	return err
}

// deliver sends one batch, retrying 502, 504, timeouts and network errors,
// and 429 or 503 that carry a Retry-After, with exponential backoff and jitter (a Retry-After is honoured), at
// most maxTries tries in all. Every try sends the same bytes (same token, same
// ikeys), so a batch that was partly stored before an error is not stored
// twice. budget, when set, is the time by which delivery must be over. It
// reports whether the server accepted the batch, and whether it is settled:
// with keepUnsent a budget that runs out before the next try returns
// (false, false), and the caller keeps the batch whole, its tries included.
func (b *batcher) deliver(p *pending, budget time.Time, keepUnsent bool) (bool, bool) {
	n := p.n
	b.mu.Lock()
	limit := b.maxTries
	base := b.backoffBase
	b.mu.Unlock()
	if limit <= 0 {
		limit = maxTries
	}
	for {
		if !b.waitNotBefore(budget) {
			b.mu.Lock()
			closed := b.closed
			b.mu.Unlock()
			if keepUnsent && !closed {
				return false, false
			}
			b.fail(n, "the client closed before it could be sent")
			return false, true
		}
		p.tries++
		out := b.post(p, b.budget(budget))
		switch out.class {
		case accepted:
			b.counts.add(int64(n), 0, 0)
			return true, true
		case encodingRefused:
			// The server takes no zstd: this batch and every later one go plain,
			// the same JSON bytes, so the token and ikeys are unchanged. Not a try.
			b.mu.Lock()
			b.compress = false
			b.mu.Unlock()
			p.tries--
		case retryable:
			if out.status == http.StatusTooManyRequests && out.hasRetryAfter && p.n > reducedBatchPoints && len(p.items) == p.n {
				// Nothing was stored on a 429: the points go back to the front,
				// in order, and leave again as batches of at most 100.
				b.pushNotBefore(out.retryAfter + b.jitter())
				b.splitBack(p, true)
				return false, true
			}
			if out.hasRetryAfter {
				b.pushNotBefore(out.retryAfter + b.jitter())
			} else {
				b.mu.Lock()
				r := b.rng.Float64()
				b.mu.Unlock()
				b.pushNotBefore(BackoffDelay(p.tries, r, base))
			}
			if p.tries >= limit {
				if !out.hasRetryAfter && (out.status == http.StatusTooManyRequests || out.status == http.StatusServiceUnavailable) {
					// A 429 or 503 that never named a wait: nothing was stored and
					// nothing failed. The points go back to the front of the buffer
					// and the client rests one more (capped) backoff step first.
					b.mu.Lock()
					r := b.rng.Float64()
					b.mu.Unlock()
					b.pushNotBefore(BackoffDelay(p.tries+1, r, base))
					b.splitBack(p, false)
					return false, true
				}
				b.fail(n, fmt.Sprintf("%s, %d tries", out.detail, p.tries))
				return false, true
			}
		default:
			b.fail(n, out.detail)
			return false, true
		}
	}
}

// splitBack puts the points of p
// back at the front of the queue, in their order with their own time. With
// lower it also lowers the points cap to 100 for good (a 429 with Retry-After);
// without it the cap stays (a 429 or 503 that never named a wait). They
// are not failed. When the buffer would pass its bound the oldest are dropped
// and counted, as add does. p is emptied, so the caller counts nothing twice.
func (b *batcher) splitBack(p *pending, lower bool) {
	b.mu.Lock()
	if lower && b.pointsCap > reducedBatchPoints {
		b.pointsCap = reducedBatchPoints
	}
	items := p.items
	p.items = nil
	p.n = 0
	over := len(items) + b.q.len() - maxBufferPoints
	dropped := 0
	if over > 0 {
		if over > len(items) {
			over = len(items)
		}
		items = items[over:]
		dropped = over
		b.counts.add(0, 0, int64(dropped))
	}
	for i := range items {
		b.qBytes += itemSize(&items[i])
	}
	b.q.pushFront(items)
	onDrop := b.onDrop
	b.mu.Unlock()
	if dropped > 0 && onDrop != nil {
		func() {
			defer func() { _ = recover() }()
			onDrop(dropped, b.counts.get().Dropped)
		}()
	}
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

// budget returns the deadline delivery must keep: the given one, or the
// close deadline once Close has started, whichever is earlier. It holds
// whatever the client's timeout is: a timeout of 0 means no request timeout,
// never a Close that can hang.
func (b *batcher) budget(budget time.Time) time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed && (budget.IsZero() || b.closeDeadline.Before(budget)) {
		return b.closeDeadline
	}
	return budget
}

// waitNotBefore waits until a Retry-After or connect wait is over. It
// returns false, without waiting, when that would end after the budget.
func (b *batcher) waitNotBefore(budget time.Time) bool {
	for {
		b.mu.Lock()
		notBefore, closed := b.notBefore, b.closed
		b.mu.Unlock()
		deadline := b.budget(budget)
		now := time.Now()
		if !now.Before(notBefore) {
			return true
		}
		if !deadline.IsZero() && notBefore.After(deadline) {
			return false
		}
		t := time.NewTimer(notBefore.Sub(now))
		if closed {
			<-t.C
			return true
		}
		select {
		case <-t.C:
			return true
		case <-b.stop:
			// Close started: look again with its deadline.
			t.Stop()
		}
	}
}

func (b *batcher) pushNotBefore(wait time.Duration) {
	b.mu.Lock()
	if t := time.Now().Add(wait); t.After(b.notBefore) {
		b.notBefore = t
	}
	b.mu.Unlock()
}

func (b *batcher) jitter() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.maxJitter <= 0 {
		return 0
	}
	return time.Duration(b.rng.Int63n(int64(b.maxJitter)))
}

// post sends one batch request and sorts the answer into an outcome class.
func (b *batcher) post(p *pending, budget time.Time) outcome {
	b.mu.Lock()
	timeout := b.timeout
	compress := b.compress
	b.mu.Unlock()
	body := p.body
	compressed := false
	if compress && p.n >= compressMinPoints {
		if !p.zdone {
			p.zdone = true
			if z := zstdEncode(p.body); z != nil && len(z) <= maxCompressed {
				p.zbody = z
			}
		}
		if p.zbody != nil {
			body = p.zbody
			compressed = true
		}
	}
	ctx := context.Background()
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	if !budget.IsZero() && (deadline.IsZero() || budget.Before(deadline)) {
		deadline = budget
	}
	// The context is always cancellable, so that a request already under way can
	// be ended at the close deadline when the client's timeout is 0. Nothing is
	// replayed: the batch is only counted.
	var cancel context.CancelFunc
	if deadline.IsZero() {
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = context.WithDeadline(ctx, deadline)
	}
	b.mu.Lock()
	b.inFlight = cancel
	b.mu.Unlock()
	defer func() {
		cancel()
		b.mu.Lock()
		b.inFlight = nil
		b.mu.Unlock()
	}()

	// Which phase an error came from: a connection asked for and not got
	// means no byte of the request was sent.
	var phaseMu sync.Mutex
	var asked, got bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			phaseMu.Lock()
			asked, got = true, false
			phaseMu.Unlock()
		},
		GotConn: func(httptrace.GotConnInfo) {
			phaseMu.Lock()
			got = true
			phaseMu.Unlock()
		},
	}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodPost, b.baseURL, bytes.NewReader(body))
	if err != nil {
		return outcome{class: failed, detail: "the base URL is not valid"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-EzStat-Strict", "1")
	req.Header.Set("User-Agent", userAgent)
	if p.token != "" {
		req.Header.Set("X-Ez-Batch-Id", p.token)
	}
	if compressed {
		req.Header.Set("Content-Encoding", "zstd")
	}

	resp, err := b.http.Do(req)
	if err != nil {
		b.transport.CloseIdleConnections()
		phaseMu.Lock()
		connecting := asked && !got
		phaseMu.Unlock()
		// Sent or not, it goes again: the same token and ikeys let the server
		// drop whatever part of the batch it already stored.
		switch {
		case connecting:
			return outcome{class: retryable, detail: "could not connect"}
		case isTimeout(err):
			return outcome{class: retryable, detail: "no answer in time"}
		default:
			return outcome{class: retryable, detail: "connection lost"}
		}
	}
	answer, readErr := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes))
	resp.Body.Close()
	if readErr != nil {
		b.transport.CloseIdleConnections()
	}

	status := resp.StatusCode
	switch {
	case status >= 200 && status <= 299:
		if readErr == nil && isErrorAnswer(answer) {
			return outcome{class: failed, status: status, detail: fmt.Sprintf("HTTP %d with an error answer", status)}
		}
		return outcome{class: accepted, status: status}
	case compressed && (status == http.StatusUnsupportedMediaType || status == http.StatusBadRequest):
		// 415: no zstd here. 400 to a zstd body: a server with decoding off read
		// the zstd bytes as JSON. The batch goes again uncompressed.
		return outcome{class: encodingRefused, status: status, detail: fmt.Sprintf("HTTP %d", status)}
	case status == http.StatusTooManyRequests || status == http.StatusBadGateway ||
		status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout:
		if answerSaysNoRetry(answer) {
			return outcome{class: failed, status: status, detail: fmt.Sprintf("HTTP %d, the server said not to retry", status)}
		}
		wait, ok := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		return outcome{class: retryable, status: status, retryAfter: wait, hasRetryAfter: ok,
			detail: fmt.Sprintf("HTTP %d", status)}
	}
	return outcome{class: failed, status: status, detail: fmt.Sprintf("HTTP %d", status)}
}

// fail counts n points as failed and logs one line about them.
func (b *batcher) fail(n int, why string) {
	b.counts.add(0, int64(n), 0)
	b.logf("ezstat: batch of %s not sent: %s", points(n), why)
}

// loggerSemEntry is the semaphore of one *log.Logger and how many open
// clients log to it. The registry keeps the entry only while a client that
// uses the logger is open, so a closed client's logger can be collected.
type loggerSemEntry struct {
	sem  chan struct{}
	refs int
}

var (
	loggerSemMu  sync.Mutex
	loggerSemMap = map[*log.Logger]*loggerSemEntry{} // guarded by loggerSemMu
)

// reentryWait is how long a line waits for the logger. A line raised from
// inside the logger (a writer that records points) never gets it, and is
// dropped after this long instead of deadlocking. A line from another
// goroutine that waits longer than this behind a slow writer is dropped too.
const reentryWait = 2 * time.Second

// loggerSem registers one more open client for l and returns l's semaphore.
func loggerSem(l *log.Logger) chan struct{} {
	if l == nil {
		return nil
	}
	loggerSemMu.Lock()
	defer loggerSemMu.Unlock()
	e := loggerSemMap[l]
	if e == nil {
		e = &loggerSemEntry{sem: make(chan struct{}, 1)}
		loggerSemMap[l] = e
	}
	e.refs++
	return e.sem
}

// releaseLoggerSem unregisters one client for l. When no open client is left
// the entry is deleted, unless another client registered l in the meantime.
func releaseLoggerSem(l *log.Logger, sem chan struct{}) {
	if l == nil {
		return
	}
	loggerSemMu.Lock()
	defer loggerSemMu.Unlock()
	e := loggerSemMap[l]
	if e == nil || e.sem != sem {
		return
	}
	e.refs--
	if e.refs <= 0 {
		delete(loggerSemMap, l)
	}
}

// logf writes one line to the logger, if there is one, with the API key taken out.
func (b *batcher) logf(format string, args ...interface{}) {
	if b.logger == nil {
		return
	}
	line := redactKey(fmt.Sprintf(format, args...), b.apiKey)
	sem := b.logSem
	if atomic.LoadInt32(&b.logSemReleased) == 1 {
		// This client has left the registry. If an open client registered the
		// same logger since, share its semaphore, so that a line raised from
		// inside that client's Print waits and is dropped instead of deadlocking.
		loggerSemMu.Lock()
		if e := loggerSemMap[b.logger]; e != nil {
			sem = e.sem
		}
		loggerSemMu.Unlock()
	}
	select {
	case sem <- struct{}{}:
	default:
		t := time.NewTimer(reentryWait)
		select {
		case sem <- struct{}{}:
			t.Stop()
		case <-t.C:
			// The timer can win a tie with a slot that is free: look once more
			// before dropping the line.
			select {
			case sem <- struct{}{}:
			default:
				atomic.AddInt64(&b.droppedLogLines, 1)
				return
			}
		}
	}
	defer func() { <-sem }()
	b.logger.Print(line)
}

func points(n int) string {
	if n == 1 {
		return "1 point"
	}
	return strconv.Itoa(n) + " points"
}

// validStatName applies the server's acceptance rule for stat names: take
// out HTML tags, then the characters < > " ' &, then trim; what is left must
// be 1 to 128 letters, digits, spaces, dots, underscores or hyphens.
func validStatName(raw string) bool {
	if strings.Trim(raw, serverTrimSet) == "" {
		return false
	}
	cleaned := strings.Map(func(r rune) rune {
		switch r {
		case '<', '>', '"', '\'', '&':
			return -1
		}
		return r
	}, stripHTMLTags(raw))
	cleaned = strings.Trim(cleaned, serverTrimSet)
	if cleaned == "" || len(cleaned) > maxStatNameLength {
		return false
	}
	for i := 0; i < len(cleaned); i++ {
		c := cleaned[i]
		ok := 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' ||
			c == '_' || c == '-' || c == '.' || c == ' '
		if !ok {
			return false
		}
	}
	return true
}

// stripHTMLTags removes each "<" through the first ">" after it, in one
// pass, the way the server does.
func stripHTMLTags(s string) string {
	open := strings.IndexByte(s, '<')
	if open == -1 {
		return s
	}
	var out strings.Builder
	pos := 0
	for open != -1 {
		rel := strings.IndexByte(s[open+1:], '>')
		if rel == -1 {
			break
		}
		out.WriteString(s[pos:open])
		pos = open + 1 + rel + 1
		if next := strings.IndexByte(s[pos:], '<'); next == -1 {
			open = -1
		} else {
			open = pos + next
		}
	}
	out.WriteString(s[pos:])
	return out.String()
}

// parseRetryAfter reads a Retry-After header, in seconds or as an HTTP
// date. It reports false when the header is missing or does not parse.
// Waits longer than maxRetryAfter are cut to it.
func parseRetryAfter(v string, now time.Time) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	digits := true
	for i := 0; i < len(v); i++ {
		if v[i] < '0' || v[i] > '9' {
			digits = false
			break
		}
	}
	if digits {
		secs, err := strconv.ParseUint(v, 10, 64)
		if err != nil || secs > uint64(maxRetryAfter/time.Second) {
			return maxRetryAfter, true
		}
		return time.Duration(secs) * time.Second, true
	}
	when, err := http.ParseTime(v)
	if err != nil {
		return 0, false
	}
	wait := when.Sub(now)
	if wait < 0 {
		wait = 0
	}
	if wait > maxRetryAfter {
		wait = maxRetryAfter
	}
	return wait, true
}

// isErrorAnswer reports a JSON answer whose "status" is "error". Some
// refusals can arrive with HTTP 200 and such a body. Keys are matched exactly
// (encoding/json would match "Status" too); the shared rule of the SDKs.
func isErrorAnswer(body []byte) bool {
	var answer map[string]json.RawMessage
	if json.Unmarshal(body, &answer) != nil {
		return false
	}
	return string(answer["status"]) == `"error"`
}

// hasErrorField reports a JSON answer whose "error" is a non-empty string or
// true (the /api/v1 shape). Other values (0, false, null, "", [], {}) are not a
// refusal. The same rule in every SDK.
func hasErrorField(body []byte) bool {
	var answer map[string]json.RawMessage
	if json.Unmarshal(body, &answer) != nil {
		return false
	}
	raw := answer["error"]
	if string(raw) == "true" {
		return true
	}
	var str string
	return json.Unmarshal(raw, &str) == nil && str != ""
}

func isTimeout(err error) bool {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// redactKey replaces the API key, as written and in its escaped forms,
// with [redacted].
func redactKey(s, key string) string {
	if key == "" {
		return s
	}
	quoted, _ := json.Marshal(key)
	qe := url.QueryEscape(key)
	// The raw key, the form encoding (a space as + and as %20), the path encoding,
	// the strict percent encoding of every byte outside the unreserved set, and JSON.
	forms := []string{key, qe, strings.ReplaceAll(qe, "+", "%20"), url.PathEscape(key), strictEscape(key), string(quoted[1 : len(quoted)-1])}
	for _, form := range forms {
		if form != "" {
			s = strings.ReplaceAll(s, form, "[redacted]")
		}
	}
	return s
}

// strictEscape percent-encodes every byte that is not an unreserved character
// (letters, digits, - . _ ~), the form a client or a proxy writes when it
// escapes a whole key, including & = + and /.
func strictEscape(key string) string {
	var b strings.Builder
	for i := 0; i < len(key); i++ {
		c := key[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// binaryFill fills b from r when crypto/rand fails (it practically never does).
func binaryFill(b []byte, r *mrand.Rand) {
	for i := range b {
		b[i] = byte(r.Intn(256))
	}
}
