package therundown

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"
)

const (
	testKey = "test-key-123"
	// sportsBody is an answer to Sports.List, the call most tests make.
	sportsBody = `{"sports":[{"sport_id":4,"sport_name":"NBA"}]}`
	// deadURL is an address that nothing listens on.
	deadURL = "http://127.0.0.1:1"
)

// A testServer is a local server that records the requests it gets.
type testServer struct {
	url string
	mu  sync.Mutex
	// seen holds the requests, and waits the waits of the server's clients between attempts.
	seen  []request
	waits []time.Duration
}

type request struct {
	*http.Request
	body string
}

// newServer starts a server that gives the nth request the nth answer. The last one repeats.
func newServer(t *testing.T, answers ...http.HandlerFunc) *testServer {
	s := new(testServer)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.seen = append(s.seen, request{r, string(body)})
		answer := answers[min(len(s.seen), len(answers))-1]
		s.mu.Unlock()
		answer(w, r)
	}))
	t.Cleanup(server.Close)
	s.url = server.URL
	return s
}

// answer is an answer with a status, a body, and headers as name, value pairs.
func answer(status int, body string, headers ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < len(headers); i += 2 {
			w.Header().Set(headers[i], headers[i+1])
		}
		w.WriteHeader(status)
		io.WriteString(w, body)
	}
}

// silence is an answer that never comes.
func silence(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }

// halfAnswer is an answer whose body never comes.
func halfAnswer(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Length", "1000")
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

// hangUp ends the connection without an answer.
func hangUp(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }

// requests returns the requests so far.
func (s *testServer) requests() []request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.seen)
}

// client returns a client of this server with the test key. It records its waits instead of
// waiting. Its jitter is fixed halfway, so a backoff is exactly 500 ms, then 1 s, 2 s and so on.
func (s *testServer) client(opts ...Option) *Client {
	client := NewClient(append([]Option{WithAPIKey(testKey), WithBaseURL(s.url)}, opts...)...)
	client.t.random = func() float64 { return 0.5 }
	client.t.sleep = func(_ context.Context, d time.Duration) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.waits = append(s.waits, d)
		return nil
	}
	return client
}

// clearKeyEnv makes both key variables empty for the test.
func clearKeyEnv(t *testing.T) {
	t.Setenv("THERUNDOWN_API_KEY", "")
	t.Setenv("RUNDOWN_KEY", "")
}

// errOf returns the error of a call.
func errOf[T any](_ T, _ *Response, err error) error { return err }
