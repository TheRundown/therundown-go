package therundown

import (
	"context"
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

// Helpers shared by the REST tests. Nothing here talks to a real network: servers are
// httptest servers on 127.0.0.1, and "connection refused" uses a port that was just closed.

// sportsBody is a small valid answer for Sports.List, the call most tests use.
const sportsBody = `{"sports":[{"sport_id":4,"sport_name":"NBA"}]}`

// A reply is one scripted answer of a scripted server. A nil *reply makes the server hold the
// request open until the test ends.
type reply struct {
	status int               // 0 means 200
	header map[string]string // extra response headers
	body   string
	delay  time.Duration // wait this long before answering
}

// ok is a 200 reply with a JSON body.
func ok(body string) *reply { return &reply{body: body} }

// failure is a reply with an error status. Extra response headers come as name, value pairs.
func failure(status int, body string, headers ...string) *reply {
	r := &reply{status: status, body: body, header: map[string]string{}}
	for i := 0; i+1 < len(headers); i += 2 {
		r.header[headers[i]] = headers[i+1]
	}
	return r
}

// A recordedRequest is what a scripted server saw of one request.
type recordedRequest struct {
	Method   string
	Path     string // the escaped path, as it arrived
	RawQuery string
	Query    [][2]string // decoded name and value pairs, in the order they arrived
	Header   http.Header
	Body     []byte
}

// scripted is a test server that answers from a script and records every request. Entry N
// answers request N, and the last entry repeats. A nil entry blocks until the test ends.
type scripted struct {
	*httptest.Server

	mu      sync.Mutex
	replies []*reply
	seen    []recordedRequest
	hits    chan struct{} // gets one value for every request that arrives
	release chan struct{} // closed at the end of the test, to free blocked handlers
}

// newScripted starts a scripted server and registers its cleanup. The cleanup first frees
// every blocked handler, so Close never hangs.
func newScripted(t *testing.T, replies ...*reply) *scripted {
	t.Helper()
	s := &scripted{replies: replies, hits: make(chan struct{}, 1024), release: make(chan struct{})}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(func() {
		close(s.release)
		s.Server.Close()
	})
	return s
}

func (s *scripted) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	index := len(s.seen)
	s.seen = append(s.seen, recordedRequest{
		Method:   r.Method,
		Path:     r.URL.EscapedPath(),
		RawQuery: r.URL.RawQuery,
		Query:    queryPairs(r.URL.RawQuery),
		Header:   r.Header.Clone(),
		Body:     body,
	})
	var rep *reply
	if len(s.replies) > 0 {
		rep = s.replies[min(index, len(s.replies)-1)]
	} else {
		rep = ok(sportsBody)
	}
	s.mu.Unlock()
	select {
	case s.hits <- struct{}{}:
	default:
	}
	if rep == nil {
		select {
		case <-s.release:
		case <-r.Context().Done():
		}
		return
	}
	if rep.delay > 0 {
		select {
		case <-time.After(rep.delay):
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	for name, value := range rep.header {
		w.Header().Set(name, value)
	}
	status := rep.status
	if status == 0 {
		status = 200
	}
	w.WriteHeader(status)
	io.WriteString(w, rep.body)
}

// requests returns a copy of everything recorded so far.
func (s *scripted) requests() []recordedRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedRequest(nil), s.seen...)
}

// count is the number of requests the server has seen.
func (s *scripted) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen)
}

// only returns the single recorded request, and fails the test if there is not exactly one.
func (s *scripted) only(t *testing.T) recordedRequest {
	t.Helper()
	got := s.requests()
	if len(got) != 1 {
		t.Fatalf("server saw %d requests, want 1", len(got))
	}
	return got[0]
}

// waitForRequest blocks until a request has reached the server.
func (s *scripted) waitForRequest(t *testing.T) {
	t.Helper()
	select {
	case <-s.hits:
	case <-time.After(5 * time.Second):
		t.Fatal("no request reached the server")
	}
}

// queryPairs splits a raw query string into decoded pairs, or returns nil for an empty one.
func queryPairs(raw string) [][2]string {
	if raw == "" {
		return nil
	}
	return splitQuery(raw)
}

// values returns every decoded value of one query parameter, in order.
func (r recordedRequest) values(name string) []string {
	var out []string
	for _, p := range r.Query {
		if p[0] == name {
			out = append(out, p[1])
		}
	}
	return out
}

// names returns the decoded parameter names in order.
func (r recordedRequest) names() []string {
	var out []string
	for _, p := range r.Query {
		out = append(out, p[0])
	}
	return out
}

// A sleeper stands in for the transport's sleep, so no test waits on a real retry delay. It
// records every wait.
type sleeper struct {
	mu     sync.Mutex
	delays []time.Duration
	// onSleep, when set, runs on every wait and its error is returned.
	onSleep func(ctx context.Context) error
}

func (s *sleeper) sleep(ctx context.Context, d time.Duration) error {
	s.mu.Lock()
	s.delays = append(s.delays, d)
	hook := s.onSleep
	s.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	return nil
}

func (s *sleeper) waits() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Duration(nil), s.delays...)
}

// clearKeyEnv makes both key variables empty for the test.
func clearKeyEnv(t *testing.T) {
	t.Helper()
	t.Setenv("THERUNDOWN_API_KEY", "")
	t.Setenv("RUNDOWN_KEY", "")
}

// useFakeTime swaps the client's sleep for a recorder and fixes the jitter at 0.5, which makes
// the backoff exactly 500 ms, 1 s, 2 s and so on.
func useFakeTime(c *Client) *sleeper {
	s := &sleeper{}
	c.t.sleep = s.sleep
	c.t.random = func() float64 { return 0.5 }
	return s
}

// newTestClient returns a client for the server at baseURL with the fake key, and its sleep
// recorder. Extra options come last, so they can override the key or the base URL. Retry waits
// are never real.
func newTestClient(t *testing.T, baseURL string, opts ...Option) (*Client, *sleeper) {
	t.Helper()
	clearKeyEnv(t)
	all := append([]Option{WithAPIKey(testKey), WithBaseURL(baseURL)}, opts...)
	c := NewClient(all...)
	return c, useFakeTime(c)
}

// newKeylessClient is like newTestClient but has no API key.
func newKeylessClient(t *testing.T, baseURL string, opts ...Option) (*Client, *sleeper) {
	t.Helper()
	clearKeyEnv(t)
	all := append([]Option{WithBaseURL(baseURL)}, opts...)
	c := NewClient(all...)
	return c, useFakeTime(c)
}

// deadURL returns the address of a local port that nothing listens on, so a connection to it
// is refused.
func deadURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr
}

// A countingTransport counts the requests that pass through it.
type countingTransport struct {
	n atomic.Int32
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n.Add(1)
	return http.DefaultTransport.RoundTrip(r)
}

// countingClient returns an HTTP client that counts its requests, and the counter.
func countingClient() (*http.Client, *countingTransport) {
	ct := &countingTransport{}
	return &http.Client{Transport: ct}, ct
}

// errOf keeps only the error of a generated service call, so a call can sit in a table:
// errOf(c.Events.Get(ctx, "", nil)).
func errOf[T any](_ T, _ *Response, err error) error { return err }

// respOf keeps only the Response of a generated service call.
func respOf[T any](_ T, resp *Response, _ error) *Response { return resp }

// containsAny returns the first text that holds the needle.
func containsAny(needle string, texts ...string) (string, bool) {
	for _, text := range texts {
		if strings.Contains(text, needle) {
			return text, true
		}
	}
	return "", false
}
