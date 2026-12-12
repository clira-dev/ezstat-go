package ezstat

// 0.4.0 batching: defaults, flush triggers, splitting, compression threshold
// and fallback, retry classification, ikeys across retries, buffer bound,
// opt-out, and a mock engine that stores part of a batch before a 503 (the
// engine's lane-commit case). Every server is an httptest server on 127.0.0.1.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

var ikeyRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

type rec struct {
	path   string
	header http.Header
	body   []byte // decoded
	zstd   bool
	wire   int
	at     time.Time
}

type point struct {
	Stat  string   `json:"stat"`
	Count *int64   `json:"count,omitempty"`
	Value *float64 `json:"value,omitempty"`
	T     int64    `json:"t"`
	Ikey  string   `json:"ikey"`
}

type batchBody struct {
	Ezkey string  `json:"ezkey"`
	Batch string  `json:"batch"`
	Data  []point `json:"data"`
}

// stub records requests, plays a script ("ok", "partial503", "reset",
// "reset-after-store", or an int status, or "status:retry-after"), and
// stores points deduplicated on (stat, t, ikey).
type stub struct {
	mu     sync.Mutex
	reqs   []rec
	script []string
	stored map[string]int
	// heavy429 bookkeeping: batches above heavyAbove points get 429 + Retry-After.
	heavyAbove int
	values     map[float64]int
	accepted   []int // size of the batch each stored point came in
	ts         map[int64]int
	srv        *httptest.Server
}

func newStub(t *testing.T) *stub {
	s := &stub{stored: map[string]int{}, values: map[float64]int{}, ts: map[int64]int{}, heavyAbove: 100}
	dec, _ := zstd.NewReader(nil)
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		z := r.Header.Get("Content-Encoding") == "zstd"
		body := raw
		if z {
			var err error
			if body, err = dec.DecodeAll(raw, nil); err != nil {
				w.WriteHeader(400)
				return
			}
		}
		s.mu.Lock()
		action := "ok"
		if len(s.script) > 0 {
			action, s.script = s.script[0], s.script[1:]
		}
		s.reqs = append(s.reqs, rec{r.URL.Path, r.Header.Clone(), body, z, len(raw), time.Now()})
		if strings.HasSuffix(r.URL.Path, "/api/ez") && (action == "ok" || action == "partial503" || action == "reset-after-store") {
			var bb batchBody
			_ = json.Unmarshal(body, &bb)
			for i, p := range bb.Data {
				if action == "partial503" && i%2 == 1 {
					continue
				}
				s.stored[fmt.Sprintf("%s|%d|%s", p.Stat, p.T, p.Ikey)]++
			}
		}
		s.mu.Unlock()
		switch {
		case action == "reset" || action == "reset-after-store":
			hj, _ := w.(http.Hijacker)
			conn, _, _ := hj.Hijack()
			conn.Close()
			return
		case action == "partial503":
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(503)
			_, _ = w.Write([]byte(`{"status":"error","msg":"lane commit failed"}`))
			return
		case action == "heavy429":
			var bb batchBody
			_ = json.Unmarshal(body, &bb)
			if len(bb.Data) > s.heavyAbove {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(429)
				_, _ = w.Write([]byte(`{"status":"error","msg":"over budget"}`))
				return
			}
			s.mu.Lock()
			for _, p := range bb.Data {
				s.stored[fmt.Sprintf("%s|%d|%s", p.Stat, p.T, p.Ikey)]++
				if p.Value != nil {
					s.values[*p.Value]++
				}
				s.accepted = append(s.accepted, len(bb.Data))
				s.ts[p.T]++
			}
			s.mu.Unlock()
			_, _ = w.Write([]byte(`{"status":200,"msg":"ok"}`))
			return
		case strings.HasPrefix(action, "body:"):
			// "body:<status>:<retry-after or empty>:<text>"
			parts := strings.SplitN(action, ":", 4)
			var status int
			fmt.Sscanf(parts[1], "%d", &status)
			if parts[2] != "" {
				w.Header().Set("Retry-After", parts[2])
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(parts[3]))
			return
		case action != "ok":
			var status int
			var ra string
			if i := strings.IndexByte(action, ':'); i > 0 {
				fmt.Sscanf(action[:i], "%d", &status)
				ra = action[i+1:]
			} else {
				fmt.Sscanf(action, "%d", &status)
			}
			if ra != "" {
				w.Header().Set("Retry-After", ra)
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"status":"error","msg":"x"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":200,"msg":"ok"}`))
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *stub) push(a ...string) { s.mu.Lock(); s.script = append(s.script, a...); s.mu.Unlock() }
func (s *stub) n() int           { s.mu.Lock(); defer s.mu.Unlock(); return len(s.reqs) }
func (s *stub) get(i int) rec    { s.mu.Lock(); defer s.mu.Unlock(); return s.reqs[i] }
func (s *stub) reset()           { s.mu.Lock(); s.reqs = nil; s.mu.Unlock() }
func (s *stub) wait(n int, d time.Duration) int {
	end := time.Now().Add(d)
	for s.n() < n && time.Now().Before(end) {
		time.Sleep(5 * time.Millisecond)
	}
	return s.n()
}
func (s *stub) body(i int) batchBody {
	var bb batchBody
	_ = json.Unmarshal(s.get(i).body, &bb)
	return bb
}

func client04(s *stub, o Options) *Client {
	o.BaseURL = s.srv.URL + "/api/ez"
	if o.BackoffBase == 0 {
		o.BackoffBase = 20 * time.Millisecond
	}
	if o.Timeout == 0 {
		o.Timeout = 2 * time.Second
	}
	return NewClientWithOptions(testKey, o)
}

func TestBatchingOnByDefault(t *testing.T) {
	if NewClient(testKey).batch == nil || NewClientWithOptions(testKey, Options{}).batch == nil {
		t.Fatal("batching must be on by default")
	}
	if NewClientWithOptions(testKey, Options{DisableBatching: true}).batch != nil {
		t.Fatal("DisableBatching must turn it off")
	}
	if flushInterval != 10*time.Second || fastFlushInterval != time.Second || maxFlushInterval != 30*time.Second ||
		maxBatchPoints != 1000 || maxBatchBytes != 64<<10 || maxBufferPoints != 10000 ||
		compressMinPoints != 10 || maxTries != 5 {
		t.Fatal("0.4 constants changed")
	}
	if maxBufferPoints < maxBatchPoints {
		t.Fatal("a full batch must fit the buffer")
	}
}

// S1: the flush interval is 10 s by default. The deadline is read from the
// flusher instead of waiting 10 s of real time. Jitter 0: the drawn wait is
// exactly the interval (ezstat_jitter041_test.go covers the 8-12 s band).
func TestDefaultFlushIntervalIsTenSeconds(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{FlushJitter: jitterOpt(0)})
	defer c.Close()
	if c.batch.flushInterval != 10*time.Second {
		t.Fatalf("flush interval %s, want 10s", c.batch.flushInterval)
	}
	_ = c.Count("tick", 1)
	c.batch.mu.Lock()
	wait := c.batch.flushWaitLocked()
	c.batch.mu.Unlock()
	if wait > 10*time.Second || wait < 10*time.Second-200*time.Millisecond {
		t.Fatalf("the oldest point still waits %s, want 10s", wait)
	}
	// The 2 s default is gone: nothing goes out before the interval.
	time.Sleep(1500 * time.Millisecond)
	if s.n() != 0 {
		t.Fatalf("%d requests before the flush interval", s.n())
	}
	if err := c.Close(); err != nil || s.n() != 1 {
		t.Fatalf("close: %v, %d requests", err, s.n())
	}
}

// S1: the interval option is honoured, and the wait is exactly it (no jitter).
func TestFlushIntervalOptionIsHonoured(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{FlushInterval: 300 * time.Millisecond, FlushJitter: jitterOpt(0)})
	defer c.Close()
	if c.batch.flushInterval != 300*time.Millisecond {
		t.Fatalf("flush interval %s", c.batch.flushInterval)
	}
	t0 := time.Now()
	_ = c.Count("tick", 1)
	_ = c.Value("gauge", 3.5)
	c.batch.mu.Lock()
	wait := c.batch.flushWaitLocked()
	c.batch.mu.Unlock()
	if wait > 300*time.Millisecond || wait < 300*time.Millisecond-100*time.Millisecond {
		t.Fatalf("scheduled wait %s, want 300ms with no jitter", wait)
	}
	if s.wait(1, 3*time.Second) != 1 {
		t.Fatal("no batch")
	}
	d := s.get(0).at.Sub(t0)
	if d < 250*time.Millisecond || d > 1500*time.Millisecond {
		t.Fatalf("sent after %s, want about 300ms", d)
	}
	if s.get(0).zstd {
		t.Fatal("2 points must go plain")
	}
}

// S1: more than 30 s is clamped to 30 s; zero and negative use the default.
func TestFlushIntervalIsClampedAndFallsBack(t *testing.T) {
	s := newStub(t)
	cases := []struct {
		name string
		opts Options
		want time.Duration
	}{
		{"exactly 30s", Options{FlushInterval: 30 * time.Second}, 30 * time.Second},
		{"above 30s", Options{FlushInterval: 45 * time.Second}, 30 * time.Second},
		{"far above 30s", Options{FlushInterval: time.Hour}, 30 * time.Second},
		{"zero", Options{}, 10 * time.Second},
		{"negative", Options{FlushInterval: -5 * time.Second}, 10 * time.Second},
		{"one second", Options{FlushInterval: time.Second}, time.Second},
	}
	for _, tc := range cases {
		c := client04(s, tc.opts)
		if c.batch.flushInterval != tc.want {
			t.Errorf("%s: flush interval %s, want %s", tc.name, c.batch.flushInterval, tc.want)
		}
		c.Close()
	}
}

// S1/S2: fast mode is a 1 s flush interval; an explicit interval wins over it.
func TestFastModeIsOneSecond(t *testing.T) {
	s := newStub(t)
	if got := resolveFlushInterval(0, true); got != time.Second {
		t.Fatalf("fast flush interval %s, want 1s", got)
	}
	if got := resolveFlushInterval(-time.Second, true); got != 10*time.Second {
		t.Fatalf("fast with a negative interval: %s, want 10s (given but invalid)", got)
	}
	if got := resolveFlushInterval(0, false); got != 10*time.Second {
		t.Fatalf("default flush interval %s, want 10s", got)
	}
	if got := resolveFlushInterval(2*time.Second, true); got != 2*time.Second {
		t.Fatalf("an explicit interval must win over fast: %s", got)
	}
	if got := resolveFlushInterval(45*time.Second, true); got != 30*time.Second {
		t.Fatalf("clamp with fast: %s, want 30s", got)
	}
	// Jitter 0: the fast timer is exactly 1 s here (the 0.8-1.2 s band is
	// covered by ezstat_jitter041_test.go).
	c := client04(s, Options{Fast: true, FlushJitter: jitterOpt(0)})
	defer c.Close()
	if c.batch.flushInterval != time.Second {
		t.Fatalf("fast flush interval %s", c.batch.flushInterval)
	}
	t0 := time.Now()
	_ = c.Count("tick", 1)
	if s.n() != 0 {
		t.Fatal("sent at once")
	}
	if s.wait(1, 3*time.Second) != 1 {
		t.Fatal("no batch in fast mode")
	}
	if d := s.get(0).at.Sub(t0); d < 900*time.Millisecond || d > 2500*time.Millisecond {
		t.Fatalf("fast mode sent after %s, want about 1s", d)
	}
	over := client04(s, Options{Fast: true, FlushInterval: 45 * time.Second})
	defer over.Close()
	if over.batch.flushInterval != 30*time.Second {
		t.Fatalf("explicit interval with fast: %s, want 30s", over.batch.flushInterval)
	}
}

func TestOptOutSendsAtOnce(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{DisableBatching: true})
	if err := c.Count("now", 3); err != nil {
		t.Fatal(err)
	}
	if s.n() != 1 || s.get(0).path != "/ez" {
		t.Fatalf("requests %d, path %q", s.n(), s.get(0).path)
	}
}

// S2: a batch holds at most 1,000 points, and it goes out at once when the
// waiting points reach 1,000. The byte cap is raised here so the point cap
// is the one that triggers.
func TestEarlyFlushAt1000Points(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{})
	defer c.Close()
	b := c.batch
	b.mu.Lock()
	b.maxBatchBytes = 1 << 20 // the 64 KiB cap would fire first otherwise
	b.mu.Unlock()
	t0 := time.Now()
	for i := 0; i < maxBatchPoints-1; i++ {
		if err := c.Count(fmt.Sprintf("size_%d", i), 1); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(150 * time.Millisecond)
	if s.n() != 0 {
		t.Fatalf("%d requests before the 1000th point", s.n())
	}
	if err := c.Count("size_last", 1); err != nil {
		t.Fatal(err)
	}
	if s.wait(1, 2*time.Second) != 1 {
		t.Fatal("no batch at 1000 points")
	}
	if d := s.get(0).at.Sub(t0); d > time.Second {
		t.Fatalf("a full batch waited %s", d)
	}
	bb := s.body(0)
	if len(bb.Data) != maxBatchPoints {
		t.Fatalf("%d points in the batch, want %d", len(bb.Data), maxBatchPoints)
	}
	if !regexp.MustCompile(`^[0-9a-f]{32}:1$`).MatchString(bb.Batch) {
		t.Fatalf("token %q", bb.Batch)
	}
	if s.get(0).header.Get("X-Ez-Batch-Id") != bb.Batch {
		t.Fatal("X-Ez-Batch-Id header must be the token")
	}
	if !s.get(0).zstd {
		t.Fatal("1000 points must be zstd")
	}
	seen := map[string]bool{}
	for _, p := range bb.Data {
		if !ikeyRE.MatchString(p.Ikey) || seen[p.Ikey] {
			t.Fatalf("bad or repeated ikey %q", p.Ikey)
		}
		seen[p.Ikey] = true
		if d := time.Now().Unix() - p.T; d < 0 || d > 5 {
			t.Fatalf("t = %d", p.T)
		}
	}
}

// S2: 64 KiB of JSON still sends a batch at once, and no body goes over it.
func TestEarlyFlushAt64KiBStillHolds(t *testing.T) {
	s := newStub(t)
	// A size-triggered batch never waits for the timer, so the jitter is off
	// the table here whatever it is set to.
	c := client04(s, Options{FlushJitter: jitterOpt(0)})
	defer c.Close()
	t0 := time.Now()
	for i := 0; i < 2000 && s.n() == 0; i++ {
		if err := c.Value(fmt.Sprintf("n%04d_%s", i, strings.Repeat("x", 113)), 1.25); err != nil {
			t.Fatal(err)
		}
	}
	if s.wait(1, 2*time.Second) != 1 {
		t.Fatal("no early batch at 64 KiB")
	}
	if d := s.get(0).at.Sub(t0); d > time.Second {
		t.Fatalf("a full batch waited %s", d)
	}
	if n := len(s.body(0).Data); n == 0 || n >= maxBatchPoints {
		t.Fatalf("%d points: the byte cap must come first", n)
	}
	if len(s.get(0).body) > maxBatchBytes {
		t.Fatalf("body of %d bytes", len(s.get(0).body))
	}
}

// S9: a timed flush goes out after the flush interval, and two points go
// plain. The interval is set explicitly here (the default is 10 s since S1)
// and the jitter is off, so the wait is exactly the 2 s this test is named
// after; ezstat_jitter041_test.go covers the jittered band.
func TestFlushAfterTwoSeconds(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{FlushInterval: 2 * time.Second, FlushJitter: jitterOpt(0)})
	defer c.Close()
	t0 := time.Now()
	_ = c.Count("tick", 1)
	_ = c.Value("gauge", 3.5)
	if s.wait(1, 4*time.Second) != 1 {
		t.Fatal("no batch")
	}
	if d := s.get(0).at.Sub(t0); d < 1900*time.Millisecond || d > 3500*time.Millisecond {
		t.Fatalf("sent after %s", d)
	}
	if s.get(0).zstd {
		t.Fatal("2 points must go plain")
	}
}

// S2: no request ever carries more than 1,000 points.
func TestNoRequestCarriesMoreThan1000Points(t *testing.T) {
	const offered = 2500
	for _, raise := range []bool{false, true} {
		s := newStub(t)
		c := client04(s, Options{})
		b := c.batch
		if raise {
			// Without the byte cap the point cap alone splits the set.
			b.mu.Lock()
			b.maxBatchBytes = 1 << 20
			b.mu.Unlock()
		}
		for i := 0; i < offered; i++ {
			if err := c.Count(fmt.Sprintf("stat_%04d", i), 1); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		total, biggest, seen := 0, 0, map[string]bool{}
		for i := 0; i < s.n(); i++ {
			bb := s.body(i)
			if len(bb.Data) > maxBatchPoints {
				t.Fatalf("raise=%v: request %d carries %d points", raise, i, len(bb.Data))
			}
			if len(s.get(i).body) > maxBatchBytes && !raise {
				t.Fatalf("raise=%v: request %d is %d bytes", raise, i, len(s.get(i).body))
			}
			if seen[bb.Batch] {
				t.Fatalf("raise=%v: token %q twice", raise, bb.Batch)
			}
			seen[bb.Batch] = true
			total += len(bb.Data)
			if len(bb.Data) > biggest {
				biggest = len(bb.Data)
			}
		}
		if total != offered {
			t.Fatalf("raise=%v: %d points sent, %d offered", raise, total, offered)
		}
		if raise && biggest != maxBatchPoints {
			t.Fatalf("raise=%v: the biggest batch has %d points, want %d", raise, biggest, maxBatchPoints)
		}
		if st := c.Stats(); st.Sent != offered || st.Failed != 0 || st.Dropped != 0 {
			t.Fatalf("raise=%v: %+v", raise, st)
		}
	}
}

func TestExplicitFlushAndClose(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{})
	_ = c.Count("a", 1)
	if err := c.Flush(); err != nil || s.n() != 1 {
		t.Fatalf("flush: %v, %d requests", err, s.n())
	}
	_ = c.Count("b", 1)
	if err := c.Close(); err != nil || s.n() != 2 {
		t.Fatalf("close: %v, %d requests", err, s.n())
	}
	if err := c.Count("c", 1); err != ErrClosed {
		t.Fatalf("after close: %v", err)
	}
	if st := c.Stats(); st.Sent != 2 || st.Failed != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// Splitting by the 64 KiB cap: the set goes out in several requests, each
// with its own token, and no body goes over the cap.
func TestSplitByBytes(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{})
	defer c.Close()
	const offered = 1500
	for i := 0; i < offered; i++ {
		_ = c.Value(fmt.Sprintf("n%04d_%s", i, strings.Repeat("x", 113)), 1.25)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if s.n() < 2 {
		t.Fatalf("%d requests, want several", s.n())
	}
	tokens := map[string]bool{}
	total := 0
	for i := 0; i < s.n(); i++ {
		bb := s.body(i)
		if len(bb.Data) == 0 || len(bb.Data) > maxBatchPoints || len(s.get(i).body) > maxBatchBytes {
			t.Fatalf("request %d: %d points, %d bytes", i, len(bb.Data), len(s.get(i).body))
		}
		total += len(bb.Data)
		tokens[bb.Batch] = true
	}
	if total != offered {
		t.Fatalf("%d points sent, %d offered", total, offered)
	}
	if len(tokens) != s.n() {
		t.Fatal("one token per request")
	}
}

func TestCompressionThreshold(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{})
	defer c.Close()
	for i := 0; i < 9; i++ {
		_ = c.Count(fmt.Sprintf("p%d", i), 1)
	}
	_ = c.Flush()
	for i := 0; i < 10; i++ {
		_ = c.Count(fmt.Sprintf("q%d", i), 1)
	}
	_ = c.Flush()
	if s.get(0).zstd || s.get(0).header.Get("Content-Encoding") != "" {
		t.Fatal("9 points must go plain")
	}
	if !s.get(1).zstd || s.get(1).header.Get("Content-Encoding") != "zstd" || s.get(1).wire >= len(s.get(1).body) {
		t.Fatal("10 points must be zstd")
	}
}

func TestDisableCompression(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{DisableCompression: true})
	defer c.Close()
	for i := 0; i < 50; i++ {
		_ = c.Count(fmt.Sprintf("p%d", i), 1)
	}
	_ = c.Flush()
	if s.get(0).zstd {
		t.Fatal("compressed with DisableCompression")
	}
}

func TestEncodingFallback(t *testing.T) {
	for _, status := range []string{"415", "400"} {
		s := newStub(t)
		s.push(status)
		c := client04(s, Options{})
		for i := 0; i < 20; i++ {
			_ = c.Count(fmt.Sprintf("p%d", i), 1)
		}
		_ = c.Flush()
		for i := 0; i < 20; i++ {
			_ = c.Count(fmt.Sprintf("r%d", i), 1)
		}
		_ = c.Flush()
		if s.n() != 3 || !s.get(0).zstd || s.get(1).zstd || s.get(2).zstd {
			t.Fatalf("%s: %d requests", status, s.n())
		}
		if string(s.get(0).body) != string(s.get(1).body) {
			t.Fatalf("%s: the fallback must send the same JSON", status)
		}
		if st := c.Stats(); st.Sent != 40 || st.Failed != 0 {
			t.Fatalf("%s: %+v", status, st)
		}
		c.Close()
	}
}

func TestRetryClassification(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{DisableCompression: true})
	defer c.Close()
	for _, st := range []string{"429:0", "502", "503:0", "504"} {
		s.reset()
		s.push(st)
		_ = c.Count("r", 1)
		_ = c.Flush()
		if s.n() != 2 {
			t.Fatalf("HTTP %s: %d requests, want a retry", st, s.n())
		}
	}
	for _, st := range []string{"400", "401", "403", "404", "409", "413", "422", "500"} {
		s.reset()
		s.push(st)
		_ = c.Count("n", 1)
		_ = c.Flush()
		time.Sleep(50 * time.Millisecond)
		if s.n() != 1 {
			t.Fatalf("HTTP %s retried: %d requests", st, s.n())
		}
	}
}

func TestRetryAfterHonoured(t *testing.T) {
	s := newStub(t)
	s.push("429:1")
	c := client04(s, Options{Timeout: 4 * time.Second})
	defer c.Close()
	_ = c.Count("r", 1)
	_ = c.Flush()
	if s.n() != 2 || s.get(1).at.Sub(s.get(0).at) < time.Second {
		t.Fatalf("%d requests", s.n())
	}
}

func TestMaxTries(t *testing.T) {
	s := newStub(t)
	s.push("503:0", "503:0", "503:0", "503:0", "503:0")
	c := client04(s, Options{Timeout: 20 * time.Second})
	defer c.Close()
	_ = c.Count("r", 1)
	_ = c.Flush()
	if s.n() != 5 {
		t.Fatalf("%d tries", s.n())
	}
	if st := c.Stats(); st.Failed != 1 || st.Sent != 0 {
		t.Fatalf("%+v", st)
	}
	for i := 1; i < 5; i++ {
		if string(s.get(i).body) != string(s.get(0).body) {
			t.Fatal("every try must send the same body")
		}
	}
}

func TestBackoffDelay(t *testing.T) {
	b := 500 * time.Millisecond
	cases := []struct {
		tries int
		r     float64
		want  time.Duration
	}{{1, 0, 500 * time.Millisecond}, {1, 1, time.Second}, {3, 1, 4 * time.Second}, {30, 1, 30 * time.Second}}
	for _, c := range cases {
		if got := BackoffDelay(c.tries, c.r, b); got != c.want {
			t.Errorf("BackoffDelay(%d, %v) = %s, want %s", c.tries, c.r, got, c.want)
		}
	}
}

func TestIkeysSameAcrossRetries(t *testing.T) {
	s := newStub(t)
	s.push("503:0", "reset", "429:0")
	c := client04(s, Options{Timeout: 5 * time.Second})
	defer c.Close()
	for i := 0; i < 30; i++ {
		_ = c.Value(fmt.Sprintf("v%d", i%3), float64(i))
	}
	_ = c.Flush()
	if s.n() != 4 {
		t.Fatalf("%d requests", s.n())
	}
	for i := 1; i < 4; i++ {
		if string(s.get(i).body) != string(s.get(0).body) {
			t.Fatal("a retry must send the same bytes")
		}
	}
	bb := s.body(0)
	var seq uint64
	fmt.Sscanf(bb.Batch[33:], "%d", &seq)
	if bb.Data[7].Ikey != BatchIkey(bb.Data[0].Ikey[:16], seq, 7) {
		t.Fatal("ikeys are not derived from the batch")
	}
	if c.Stats().Sent != 30 {
		t.Fatalf("%+v", c.Stats())
	}
}

func TestBatchIkeyLimits(t *testing.T) {
	if k := BatchIkey("abcdefghijklmn_-", 9007199254740991, 999); !ikeyRE.MatchString(k) {
		t.Fatalf("%q", k)
	}
}

// S1: every point keeps the second it was recorded, and a retry re-sends
// that same t.
func TestTimestampIsPreservedAcrossRetries(t *testing.T) {
	s := newStub(t)
	s.push("503:0", "ok")
	c := client04(s, Options{Timeout: 5 * time.Second})
	defer c.Close()
	before := time.Now().Unix()
	if err := c.Count("tick", 1); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if s.n() != 2 {
		t.Fatalf("%d requests", s.n())
	}
	first, second := s.body(0), s.body(1)
	if len(first.Data) != 1 || len(second.Data) != 1 {
		t.Fatalf("%d and %d points", len(first.Data), len(second.Data))
	}
	if first.Data[0].T != second.Data[0].T {
		t.Fatalf("t changed on the retry: %d then %d", first.Data[0].T, second.Data[0].T)
	}
	if first.Data[0].T < before || first.Data[0].T > time.Now().Unix() {
		t.Fatalf("t = %d, recorded at %d", first.Data[0].T, before)
	}
	if string(s.get(0).body) != string(s.get(1).body) {
		t.Fatal("a retry must send the same bytes")
	}
}

func TestBufferOverflowCounted(t *testing.T) {
	s := newStub(t)
	var mu sync.Mutex
	var drops [][2]int64
	c := client04(s, Options{OnDrop: func(n int, total int64) {
		mu.Lock()
		drops = append(drops, [2]int64{int64(n), total})
		mu.Unlock()
	}})
	b := c.batch
	b.mu.Lock()
	b.started = true // no sender: everything stays in the buffer
	b.mu.Unlock()
	for i := 0; i < maxBufferPoints+25; i++ {
		_ = c.Count(fmt.Sprintf("s%d", i), 1)
	}
	if b.q.len() != maxBufferPoints || c.Dropped() != 25 || c.Stats().Dropped != 25 {
		t.Fatalf("queue %d, dropped %d", b.q.len(), c.Dropped())
	}
	if len(drops) != 25 || drops[24] != [2]int64{1, 25} {
		t.Fatalf("drops %v", drops[len(drops)-1])
	}
	if !strings.Contains(string(b.q.at(0).data), `"s25"`) {
		t.Fatal("the oldest must be dropped")
	}
	b.mu.Lock()
	for b.q.len() > 0 {
		b.q.popFront()
	}
	b.qBytes = 0
	b.started = false
	b.mu.Unlock()
	c.Close()
}

func TestIntegrationPartial503ZeroDups(t *testing.T) {
	s := newStub(t)
	s.push("partial503", "ok", "reset-after-store", "partial503", "partial503", "ok",
		"reset-after-store", "ok", "partial503", "ok", "partial503", "ok", "partial503", "ok")
	c := client04(s, Options{BackoffBase: 10 * time.Millisecond, Timeout: 30 * time.Second})
	const offered = 1200
	for i := 0; i < offered; i++ {
		_ = c.Count(fmt.Sprintf("stat_%d", i%7), 1)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	st := c.Stats()
	if st.Sent != offered || st.Failed != 0 {
		t.Fatalf("%+v", st)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	dups := 0
	for _, n := range s.stored {
		dups += n - 1
	}
	if len(s.stored) != offered {
		t.Fatalf("stored %d distinct, offered %d", len(s.stored), offered)
	}
	if dups == 0 {
		t.Fatal("the retries must really re-send stored points")
	}
}

// Ruling on MUST 2: 429 and 503 are retried with or without a Retry-After, and
// a body that says "do not retry" is final.
func TestRetryRulesMust2(t *testing.T) {
	cases := []struct {
		name     string
		script   []string
		requests int
		failed   int64
		sent     int64
	}{
		{"429 no Retry-After", []string{"429"}, 2, 0, 1},
		{"503 no Retry-After", []string{"503"}, 2, 0, 1},
		{"429 Retry-After 1", []string{"429:1"}, 2, 0, 1},
		{"503 Retry-After", []string{"503:0"}, 2, 0, 1},
		{"503 do not retry", []string{"body:503::Upstream gone, do not retry, status unknown"}, 1, 1, 0},
		{"503 DO NOT RETRY with Retry-After", []string{"body:503:0:... DO NOT RETRY, status unknown"}, 1, 1, 0},
		{"429 do not retry with Retry-After", []string{"body:429:0:do not retry"}, 1, 1, 0},
		{"502 no Retry-After", []string{"502"}, 2, 0, 1},
		{"504 no Retry-After", []string{"504"}, 2, 0, 1},
		{"429 bad Retry-After", []string{"429:soon"}, 2, 0, 1},
		{"500 do not retry", []string{"body:500::do not retry"}, 1, 1, 0},
	}
	for _, tc := range cases {
		s := newStub(t)
		s.push(tc.script...)
		c := client04(s, Options{DisableCompression: true, Timeout: 4 * time.Second})
		_ = c.Count("r", 1)
		_ = c.Flush()
		if s.n() != tc.requests {
			t.Errorf("%s: %d requests, want %d", tc.name, s.n(), tc.requests)
		}
		if st := c.Stats(); st.Failed != tc.failed || st.Sent != tc.sent {
			t.Errorf("%s: %+v", tc.name, st)
		}
		c.Close()
	}
}

func TestTimeoutStillRetried(t *testing.T) {
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&n, 1) == 1 {
			time.Sleep(600 * time.Millisecond)
			return
		}
		_, _ = w.Write([]byte(`{"status":200,"msg":"ok"}`))
	}))
	defer srv.Close()
	c := NewClientWithOptions(testKey, Options{BaseURL: srv.URL + "/api/ez", Timeout: 200 * time.Millisecond, BackoffBase: 10 * time.Millisecond})
	defer c.Close()
	_ = c.Count("r", 1)
	_ = c.Flush()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end) && c.Stats().Sent < 1; {
		_ = c.Flush()
		time.Sleep(20 * time.Millisecond)
	}
	if atomic.LoadInt32(&n) < 2 || c.Stats().Sent != 1 {
		t.Fatalf("%d requests, %+v", atomic.LoadInt32(&n), c.Stats())
	}
}

// MUST 3: the adaptive, sticky batch-size cap.
func TestAdaptiveCapSplitsHeavyBatch(t *testing.T) {
	s := newStub(t)
	s.push(repeat("heavy429", 400)...)
	c := client04(s, Options{DisableCompression: true, Timeout: 20 * time.Second, FlushInterval: 30 * time.Second})
	if c.BatchPointsCap() != 1000 {
		t.Fatalf("cap %d at start", c.BatchPointsCap())
	}
	for i := 0; i < 500; i++ {
		_ = c.Value("v", float64(i+1))
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if c.BatchPointsCap() != 100 {
		t.Fatalf("cap %d", c.BatchPointsCap())
	}
	st := c.Stats()
	if st.Sent != 500 || st.Failed != 0 || st.Dropped != 0 {
		t.Fatalf("%+v", st)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.values) != 500 {
		t.Fatalf("%d distinct values stored", len(s.values))
	}
	for v, n := range s.values {
		if n != 1 {
			t.Fatalf("value %v stored %d times", v, n)
		}
	}
	for _, n := range s.accepted {
		if n > 100 {
			t.Fatalf("an accepted batch had %d points", n)
		}
	}
	for ts := range s.ts {
		if ts < time.Now().Unix()-60 || ts > time.Now().Unix() {
			t.Fatalf("t %d not preserved", ts)
		}
	}
}

func repeat(a string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = a
	}
	return out
}

func TestCapStaysWithoutHeavy429(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{DisableCompression: true})
	defer c.Close()
	for i := 0; i < 300; i++ {
		_ = c.Count("k", 1)
	}
	_ = c.Flush()
	if c.BatchPointsCap() != 1000 {
		t.Fatalf("cap %d", c.BatchPointsCap())
	}
}

func TestCapNotLoweredBy429OnExactly100(t *testing.T) {
	s := newStub(t)
	s.push("429:0")
	c := client04(s, Options{DisableCompression: true, Timeout: 4 * time.Second})
	defer c.Close()
	for i := 0; i < 100; i++ {
		_ = c.Count("k", 1)
	}
	_ = c.Flush()
	if c.BatchPointsCap() != 1000 {
		t.Fatalf("cap %d", c.BatchPointsCap())
	}
	if s.n() != 2 || string(s.get(0).body) != string(s.get(1).body) {
		t.Fatalf("%d requests; want the same batch sent again", s.n())
	}
	if st := c.Stats(); st.Sent != 100 || st.Failed != 0 {
		t.Fatalf("%+v", st)
	}
}

// Ruling: a bare 429 or 503 is retried with backoff; after the last try the
// points go back into the buffer, not failed, and are stored once later.
func TestBareRetryAfterRequeue(t *testing.T) {
	for _, code := range []string{"503", "429"} {
		// Recovers on the second try: stored once.
		s := newStub(t)
		s.push(code)
		c := client04(s, Options{DisableCompression: true, Timeout: 4 * time.Second})
		_ = c.Count("r", 1)
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		st := c.Stats()
		s.mu.Lock()
		nstored := len(s.stored)
		s.mu.Unlock()
		if s.n() != 2 || st.Sent != 1 || st.Failed != 0 || nstored != 1 {
			t.Fatalf("%s: %d requests %+v stored %d", code, s.n(), st, nstored)
		}
		c.Close()

		// Never recovers: five tries, then the points are back in the buffer.
		s = newStub(t)
		s.push(repeat(code, maxTries)...)
		c = client04(s, Options{DisableCompression: true, Timeout: 700 * time.Millisecond})
		before := time.Now().Unix()
		for i := 0; i < 3; i++ {
			_ = c.Count("r", 1)
		}
		_ = c.Flush()
		st = c.Stats()
		if s.n() != maxTries || st.Failed != 0 || st.Sent != 0 || st.Dropped != 0 {
			t.Fatalf("%s: %d requests %+v", code, s.n(), st)
		}
		c.batch.mu.Lock()
		pend := c.batch.pendingLocked()
		c.batch.mu.Unlock()
		if pend != 3 {
			t.Fatalf("%s: %d points back in the buffer, want 3", code, pend)
		}
		if c.BatchPointsCap() != 1000 {
			t.Fatalf("%s: cap lowered to %d", code, c.BatchPointsCap())
		}
		c.SetTimeout(10 * time.Second)
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		st = c.Stats()
		if st.Sent != 3 || st.Failed != 0 {
			t.Fatalf("%s: %+v", code, st)
		}
		s.mu.Lock()
		if len(s.stored) != 3 {
			t.Fatalf("%s: stored %d, want 3", code, len(s.stored))
		}
		for key, n := range s.stored {
			var stat string
			var ts int64
			fmt.Sscanf(strings.ReplaceAll(key, "|", " "), "%s %d", &stat, &ts)
			if n != 1 || ts < before || ts > time.Now().Unix() {
				t.Fatalf("%s: %s stored %d times", code, key, n)
			}
		}
		s.mu.Unlock()
		c.Close()
	}
}

// The requeue keeps order and time and drops only the oldest on overflow.
func TestRequeueOverflowDropsOldest(t *testing.T) {
	var gotDrop, gotTotal int64
	s := newStub(t)
	c := client04(s, Options{OnDrop: func(n int, total int64) { gotDrop += int64(n); gotTotal = total }})
	b := c.batch
	var items []item
	for i := 0; i < 10; i++ {
		items = append(items, item{data: []byte(fmt.Sprintf(`{"stat":"o","count":%d,"t":%d`, i, 1000+i)), at: time.Now(), seq: uint64(i + 1)})
	}
	b.mu.Lock()
	for i := 0; i < maxBufferPoints-5; i++ {
		it := item{data: []byte(`{"stat":"q","count":1,"t":2000`), at: time.Now(), seq: uint64(100 + i)}
		b.q.push(it)
		b.qBytes += itemSize(&it)
	}
	b.mu.Unlock()
	b.splitBack(&pending{n: 10, items: items}, false)
	if st := c.Stats(); st.Dropped != 5 || st.Failed != 0 || st.Sent != 0 {
		t.Fatalf("%+v", st)
	}
	if gotDrop != 5 || gotTotal != 5 {
		t.Fatalf("on_drop %d total %d", gotDrop, gotTotal)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.q.len() != maxBufferPoints {
		t.Fatalf("buffer %d", b.q.len())
	}
	if first := b.q.at(0); first.seq != 6 || first.seq+4 != b.q.at(4).seq {
		t.Fatalf("front seq %d: the oldest 5 should be gone, the rest in order", first.seq)
	}
	if b.pointsCap != maxBatchPoints {
		t.Fatalf("cap %d", b.pointsCap)
	}
}

// No retry storm: after the five tries the client rests a longer step.
func TestBareRetryNoStorm(t *testing.T) {
	s := newStub(t)
	s.push(repeat("503", 1000)...)
	c := client04(s, Options{DisableCompression: true, Timeout: 3 * time.Second})
	defer c.Close()
	_ = c.Count("r", 1)
	_ = c.Flush()
	n := s.n()
	if n < maxTries+1 || n > 3*maxTries {
		t.Fatalf("%d requests in the window", n)
	}
	gap := s.get(maxTries).at.Sub(s.get(maxTries - 1).at)
	prev := s.get(maxTries - 1).at.Sub(s.get(maxTries - 2).at)
	if gap < 500*time.Millisecond || gap < 2*prev {
		t.Fatalf("gap after the last try %v, before it %v", gap, prev)
	}
	if st := c.Stats(); st.Failed != 0 {
		t.Fatalf("%+v", st)
	}
}

// 503 with a Retry-After is still honoured; "do not retry" on a bare 503 is final.
func TestRetryAfter503HonouredAndNoRetryFinal(t *testing.T) {
	s := newStub(t)
	s.push("503:1")
	c := client04(s, Options{DisableCompression: true, Timeout: 5 * time.Second})
	_ = c.Count("r", 1)
	start := time.Now()
	_ = c.Flush()
	if s.n() != 2 || time.Since(start) < time.Second {
		t.Fatalf("%d requests after %v", s.n(), time.Since(start))
	}
	c.Close()
	s = newStub(t)
	s.push("body:503::do not retry")
	c = client04(s, Options{DisableCompression: true, Timeout: 2 * time.Second})
	_ = c.Count("r", 1)
	_ = c.Flush()
	if st := c.Stats(); s.n() != 1 || st.Failed != 1 || st.Sent != 0 {
		t.Fatalf("%d requests %+v", s.n(), st)
	}
	c.Close()
}
