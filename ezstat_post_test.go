package ezstat

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

const testKey = "SECRETKEY-abc123"

type seen struct {
	method, path, rawQuery, contentType, body string
}

// mockServer answers every request with the given status and body and
// records what it saw. No request ever leaves the machine.
func mockServer(t *testing.T, status int, body string) (*httptest.Server, func() seen) {
	t.Helper()
	var mu sync.Mutex
	var got seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		got = seen{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Content-Type"), r.PostForm.Encode()}
		mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv, func() seen { mu.Lock(); defer mu.Unlock(); return got }
}

func TestUnbatchedSendIsPostWithKeyInBodyNotUrl(t *testing.T) {
	srv, last := mockServer(t, 200, `{"status":"ok"}`)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: srv.URL + "/api/ez"})
	if err := c.Count("signups", 3); err != nil {
		t.Fatalf("Count returned %v", err)
	}
	got := last()
	if got.method != http.MethodPost {
		t.Errorf("method = %s, want POST", got.method)
	}
	if got.path != "/ez" {
		t.Errorf("path = %s, want /ez", got.path)
	}
	if got.rawQuery != "" {
		t.Errorf("URL has a query: %q", got.rawQuery)
	}
	if strings.Contains(got.path+got.rawQuery, testKey) {
		t.Error("API key appears in the URL")
	}
	if !strings.HasPrefix(got.contentType, "application/x-www-form-urlencoded") {
		t.Errorf("content type = %q", got.contentType)
	}
	form, _ := url.ParseQuery(got.body)
	if form.Get("ezkey") != testKey || form.Get("stat") != "signups" || form.Get("count") != "3" {
		t.Errorf("body form = %v", form)
	}
	if s := c.Stats(); s.Sent != 1 || s.Failed != 0 {
		t.Errorf("stats = %+v", s)
	}
}

func TestUnbatchedValueSendsValueInBody(t *testing.T) {
	srv, last := mockServer(t, 200, `{"status":"ok"}`)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: srv.URL + "/api/ez"})
	if err := c.Value("latency", 42.5); err != nil {
		t.Fatalf("Value returned %v", err)
	}
	got := last()
	form, _ := url.ParseQuery(got.body)
	if got.method != http.MethodPost || got.rawQuery != "" || form.Get("value") != "42.500000" {
		t.Errorf("got %+v form %v", got, form)
	}
}

func TestHTTP200WithErrorBodyIsAnErrorAndKeyIsRedacted(t *testing.T) {
	srv, _ := mockServer(t, 200, `{"status":"error","msg":"datapoint limit reached for `+testKey+`"}`)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: srv.URL + "/api/ez"})
	err := c.Count("signups", 1)
	if err == nil {
		t.Fatal("a 200 with status=error was treated as success")
	}
	if !strings.Contains(err.Error(), "datapoint limit reached") {
		t.Errorf("error lacks the server message: %v", err)
	}
	if strings.Contains(err.Error(), testKey) {
		t.Errorf("error leaks the API key: %v", err)
	}
	if s := c.Stats(); s.Failed != 1 || s.Sent != 0 {
		t.Errorf("stats = %+v", s)
	}
}

func TestV1StyleErrorFieldIsSurfaced(t *testing.T) {
	srv, _ := mockServer(t, 401, `{"error":"invalid api key"}`)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: srv.URL + "/api/ez"})
	err := c.Count("signups", 1)
	if err == nil || !strings.Contains(err.Error(), "invalid api key") || !strings.Contains(err.Error(), "401") {
		t.Errorf("err = %v", err)
	}
}

func TestPlainOKBodyThatIsNotJSONIsSuccess(t *testing.T) {
	srv, _ := mockServer(t, 200, `ok`)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: srv.URL + "/api/ez"})
	if err := c.Count("signups", 1); err != nil {
		t.Errorf("err = %v", err)
	}
}

func TestVersionIs041(t *testing.T) {
	if Version != "0.4.3" {
		t.Errorf("Version = %s", Version)
	}
}

func TestHTTP200WithErrorFieldIsAnError(t *testing.T) {
	srv, _ := mockServer(t, 200, `{"error":"invalid api key"}`)
	c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: srv.URL + "/api/ez"})
	err := c.Count("signups", 1)
	if err == nil || !strings.Contains(err.Error(), "invalid api key") {
		t.Errorf("err = %v", err)
	}
}

// /ez answers 301, 302, 307 or 308 pointing at another local port. The key-bearing body
// must never reach the redirect target, and the call must return an error.
func TestRedirectsAreNotFollowedAndAreFailures(t *testing.T) {
	for _, code := range []int{301, 302, 307, 308} {
		var mu sync.Mutex
		var target []string
		tgt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			target = append(target, r.Method+" "+r.URL.RequestURI()+" "+string(b))
			mu.Unlock()
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		}))
		sourceHits := 0
		src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			sourceHits++
			mu.Unlock()
			w.Header().Set("Location", tgt.URL+"/ez")
			w.WriteHeader(code)
		}))
		c := NewClientWithOptions(testKey, Options{DisableBatching: true, BaseURL: src.URL + "/api/ez"})
		err := c.Count("signups", 1)
		mu.Lock()
		if len(target) != 0 {
			t.Errorf("%d: the redirect target was reached: %v", code, target)
		}
		if sourceHits != 1 {
			t.Errorf("%d: source hits = %d, want 1", code, sourceHits)
		}
		mu.Unlock()
		if err == nil {
			t.Errorf("%d: a redirect was treated as success", code)
		}
		if s := c.Stats(); s.Failed != 1 || s.Sent != 0 {
			t.Errorf("%d: stats = %+v", code, s)
		}
		src.Close()
		tgt.Close()
	}
}
