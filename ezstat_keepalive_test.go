package ezstat

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingServer counts TCP connections and the requests it answers. Nothing leaves the machine.
type countingServer struct {
	*httptest.Server
	conns    int32
	requests int32
	mu       sync.Mutex
	stats    []string
}

func newCountingServer(t *testing.T, h func(w http.ResponseWriter, r *http.Request, n int) bool) *countingServer {
	t.Helper()
	cs := &countingServer{}
	cs.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(atomic.AddInt32(&cs.requests, 1))
		_ = r.ParseForm()
		cs.mu.Lock()
		cs.stats = append(cs.stats, r.PostForm.Get("stat"))
		cs.mu.Unlock()
		if h != nil && h(w, r, n) {
			return
		}
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	cs.Server.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			atomic.AddInt32(&cs.conns, 1)
		}
	}
	cs.Server.Start()
	t.Cleanup(cs.Server.Close)
	return cs
}

func (cs *countingServer) statCount(stat string) int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	n := 0
	for _, s := range cs.stats {
		if s == stat {
			n++
		}
	}
	return n
}

func TestKeepAliveIsDefaultOneConnectionForManySends(t *testing.T) {
	cs := newCountingServer(t, nil)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: cs.URL + "/api/ez"})
	defer c.Close()
	const n = 25
	for i := 0; i < n; i++ {
		if err := c.Count("signups", 1); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if got := atomic.LoadInt32(&cs.conns); got != 1 {
		t.Errorf("TCP connections = %d over %d sends, want 1", got, n)
	}
	if got := atomic.LoadInt32(&cs.requests); got != n {
		t.Errorf("requests = %d, want %d", got, n)
	}
	if s := c.Stats(); s.Sent != n || s.Failed != 0 {
		t.Errorf("stats = %+v", s)
	}
}

func TestKeepAliveOptOutOpensAConnectionPerSend(t *testing.T) {
	cs := newCountingServer(t, nil)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: cs.URL + "/api/ez", DisableKeepAlive: true})
	const n = 5
	for i := 0; i < n; i++ {
		if err := c.Count("signups", 1); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if got := atomic.LoadInt32(&cs.conns); got != n {
		t.Errorf("TCP connections = %d over %d sends with keep-alive off, want %d", got, n, n)
	}
}

func TestConcurrentSendsReuseUpToThePoolSize(t *testing.T) {
	cs := newCountingServer(t, nil)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: cs.URL + "/api/ez"})
	defer c.Close()
	for round := 0; round < 3; round++ {
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := c.Count("signups", 1); err != nil {
					t.Errorf("send: %v", err)
				}
			}()
		}
		wg.Wait()
	}
	if got := atomic.LoadInt32(&cs.conns); got > 8 {
		t.Errorf("TCP connections = %d for 24 sends from 8 goroutines, want at most 8", got)
	}
}

func TestReconnectsAfterTheServerClosesTheConnection(t *testing.T) {
	cs := newCountingServer(t, nil)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: cs.URL + "/api/ez"})
	defer c.Close()
	if err := c.Count("a", 1); err != nil {
		t.Fatal(err)
	}
	// The server closes the idle connection; the client sees the close before it picks the connection again.
	cs.Server.CloseClientConnections()
	time.Sleep(100 * time.Millisecond)
	if err := c.Count("b", 1); err != nil {
		t.Fatalf("send after the server closed the connection: %v", err)
	}
	if got := atomic.LoadInt32(&cs.conns); got != 2 {
		t.Errorf("TCP connections = %d, want 2", got)
	}
	if cs.statCount("a") != 1 || cs.statCount("b") != 1 {
		t.Errorf("points seen: %v", cs.stats)
	}
}

func TestReconnectsWhenTheServerAnswersConnectionClose(t *testing.T) {
	cs := newCountingServer(t, func(w http.ResponseWriter, r *http.Request, n int) bool {
		w.Header().Set("Connection", "close")
		return false
	})
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: cs.URL + "/api/ez"})
	defer c.Close()
	for i := 0; i < 4; i++ {
		if err := c.Count("x", 1); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if got := atomic.LoadInt32(&cs.conns); got != 4 {
		t.Errorf("TCP connections = %d, want 4 (one per answer that closes)", got)
	}
}

// The server reads the point and drops the connection without an answer. The client cannot know the
// point was not stored, so it must not send it again: one request, one failure, never a duplicate.
func TestNoDuplicateWhenTheConnectionDiesAfterTheRequestWasRead(t *testing.T) {
	cs := newCountingServer(t, func(w http.ResponseWriter, r *http.Request, n int) bool {
		if r.PostForm.Get("stat") == "dies" {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return true
		}
		return false
	})
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: cs.URL + "/api/ez"})
	defer c.Close()
	if err := c.Count("warm", 1); err != nil { // the connection is now reused
		t.Fatal(err)
	}
	err := c.Count("dies", 1)
	if err == nil {
		t.Fatal("a dropped connection was reported as success")
	}
	if strings.Contains(err.Error(), testKey) {
		t.Errorf("the error shows the key: %v", err)
	}
	if got := cs.statCount("dies"); got != 1 {
		t.Errorf("the dropped point reached the server %d times, want 1", got)
	}
	if err := c.Count("after", 1); err != nil { // and the next point opens a new connection
		t.Fatalf("send after the drop: %v", err)
	}
	if s := c.Stats(); s.Sent != 2 || s.Failed != 1 {
		t.Errorf("stats = %+v, want 2 sent, 1 failed", s)
	}
}

func TestTimeoutStillAppliesWithKeepAlive(t *testing.T) {
	release := make(chan struct{})
	cs := newCountingServer(t, func(w http.ResponseWriter, r *http.Request, n int) bool {
		if n == 2 {
			<-release
		}
		return false
	})
	defer close(release)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: cs.URL + "/api/ez", Timeout: 300 * time.Millisecond})
	defer c.Close()
	if err := c.Count("fast", 1); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := c.Count("slow", 1); err == nil {
		t.Fatal("a stalled answer was reported as success")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("the call took %v with a 300ms timeout", d)
	}
}

func TestRedirectIsStillRefusedWithKeepAlive(t *testing.T) {
	var hits int32
	tgt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { atomic.AddInt32(&hits, 1) }))
	defer tgt.Close()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", tgt.URL+"/ez")
		w.WriteHeader(307)
	}))
	defer src.Close()
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: src.URL + "/api/ez"})
	defer c.Close()
	for i := 0; i < 3; i++ {
		if err := c.Count("x", 1); err == nil {
			t.Fatal("a redirect was treated as success")
		}
	}
	if atomic.LoadInt32(&hits) != 0 {
		t.Error("the redirect target was reached")
	}
}

// S1: the key is redacted before the server text is cut to 200 characters.
func TestKeyAtTheCutIsNotShownInPart(t *testing.T) {
	for _, pad := range []int{180, 188, 192, 196, 199, 200} {
		msg := strings.Repeat("x", pad) + testKey + " tail"
		srv, _ := mockServer(t, 200, fmt.Sprintf(`{"status":"error","msg":%q}`, msg))
		c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: srv.URL + "/api/ez"})
		err := c.Count("s", 1)
		if err == nil {
			t.Fatal("expected an error")
		}
		for n := 4; n <= len(testKey); n++ {
			for i := 0; i+n <= len(testKey); i++ {
				if piece := testKey[i : i+n]; strings.Contains(err.Error(), piece) {
					t.Fatalf("pad=%d: part of the key (%q) is in %q", pad, piece, err)
				}
			}
		}
	}
}

// S2: the percent-encoded forms of a key are redacted too.
func TestRedactKeyCoversEveryEncodedForm(t *testing.T) {
	key := "k &=+/%é~*'x"
	for _, form := range []string{
		key, "k+%26%3D%2B%2F%25%C3%A9~%2A%27x", "k%20%26%3D%2B%2F%25%C3%A9~%2A%27x",
		"k%20&=+%2F%25%C3%A9~%2A%27x", "k%20%26%3D%2B%2F%25%C3%A9~%2A%27x",
	} {
		if out := redactKey("a "+form+" b", key); strings.Contains(out, "k%") || !strings.Contains(out, "[redacted]") {
			t.Errorf("form %q not redacted: %q", form, out)
		}
	}
	if out := redactKey("a "+strictEscape(key)+" b", key); out != "a [redacted] b" {
		t.Errorf("strict form: %q", out)
	}
}

// S4: a trailing slash on the default base does not change the endpoint.
func TestSingleURLIgnoresATrailingSlashOnTheBatchBase(t *testing.T) {
	cases := map[string]string{
		"https://api.ezstat.dev/api/ez":  "https://api.ezstat.dev/ez",
		"https://api.ezstat.dev/api/ez/": "https://api.ezstat.dev/ez",
		"https://h/v2/api/ez":            "https://h/v2/ez",
		"https://h/custom/path":          "https://h/custom/path",
		"https://h/api/ez?x=1":           "https://h/api/ez?x=1",
		"https://h/API/EZ":               "https://h/API/EZ",
	}
	for in, want := range cases {
		if got := singleURL(in); got != want {
			t.Errorf("singleURL(%q) = %q, want %q", in, got, want)
		}
	}
}

// S5: one rule for an error answer in every SDK.
func TestErrorAnswerRuleIsTheSharedOne(t *testing.T) {
	refused := []string{`{"status":"error"}`, `{"status":"error","msg":"x"}`, `{"error":"x"}`, `{"error":"0"}`, `{"error":true}`}
	ok := []string{`{"status":"ok"}`, `{"error":0}`, `{"error":[]}`, `{}`, `{"error":false}`, `{"error":""}`, `{"error":null}`,
		`{"Status":"error"}`, `{"Error":"x"}`, `[]`, `null`, `ok`, ``, `{"status":"error"`}
	for _, body := range refused {
		if !isErrorAnswer([]byte(body)) && !hasErrorField([]byte(body)) {
			t.Errorf("%s should be a refusal", body)
		}
	}
	for _, body := range ok {
		if isErrorAnswer([]byte(body)) || hasErrorField([]byte(body)) {
			t.Errorf("%s should not be a refusal", body)
		}
	}
	// Only the first 64 KiB of an answer are read: an error after that is not seen.
	big := `{"pad":"` + strings.Repeat("x", 70<<10) + `","status":"error"}`
	srv, _ := mockServer(t, 200, big)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: srv.URL + "/api/ez"})
	if err := c.Count("s", 1); err != nil {
		t.Errorf("a 70 KB answer with the error last: %v", err)
	}
}

var _ = io.EOF
