package therundown

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"syscall"
	"testing"
	"time"
)

func TestWhatIsTriedAgain(t *testing.T) {
	var again []int
	for status := 300; status < 600; status++ {
		if _, retry := retryDelay(&APIError{StatusCode: status}, 1, defaultRetry, 0); retry {
			again = append(again, status)
		}
	}
	if want := []int{408, 429, 500, 502, 503, 504}; !slices.Equal(again, want) {
		t.Errorf("statuses tried again: %v, want %v", again, want)
	}

	asked := func(status int, limit RateLimitType, retryAfter string) error {
		return &APIError{StatusCode: status, LimitType: limit, Response: &Response{Header: http.Header{"Retry-After": {retryAfter}}}}
	}
	const no = -1
	for _, tc := range []struct {
		name    string
		err     error
		attempt int
		random  float64
		want    time.Duration
	}{
		{"another kind of error", &UnexpectedResponseError{StatusCode: 503}, 1, 0.5, no},
		{"the first wait", &ConnectionError{}, 1, 0.5, 500 * time.Millisecond},
		{"it doubles", &ConnectionError{}, 2, 0.5, time.Second},
		{"up to the longest", &ConnectionError{}, 5, 0.5, 8 * time.Second},
		{"and stays there", &ConnectionError{}, 6, 0.5, 8 * time.Second},
		{"however long it goes on", &ConnectionError{}, 1000, 0.5, 8 * time.Second},
		{"the shortest jitter", &ConnectionError{}, 1, 0, 375 * time.Millisecond},
		{"the longest jitter", &ConnectionError{}, 6, 1, 10 * time.Second},
		{"a wait the API asks for", asked(429, RateLimitRate, "2"), 3, 0, 2 * time.Second},
		{"with the longest jitter", asked(503, "", "2"), 3, 1, 2250 * time.Millisecond},
		{"the longest it may ask for", asked(503, "", "60"), 1, 0, time.Minute},
		{"a longer one", asked(503, "", "60.5"), 1, 0, no},
		{"one that cannot be read", asked(429, RateLimitUnknown, "later"), 2, 0.5, time.Second},
		{"a spent daily limit", asked(429, RateLimitDaily, "1"), 1, 0, no},
		{"a spent monthly limit", asked(429, RateLimitMonthly, "1"), 1, 0, no},
		{"a status that does not pass", asked(404, "", "1"), 1, 0, no},
	} {
		wait, retry := retryDelay(tc.err, tc.attempt, defaultRetry, tc.random)
		if !retry {
			wait = no
		}
		if wait != tc.want {
			t.Errorf("%s: wait = %v, want %v", tc.name, wait, tc.want)
		}
	}
}

func TestACallIsRetried(t *testing.T) {
	server := newServer(t, answer(503, ""), answer(429, "", "Retry-After", "2"), answer(500, `{"message":"third"}`))
	out, resp, err := server.client().Sports.List(background)
	var last *APIError
	if !errors.As(err, &last) || last.Message != "third" || last.Response != resp || resp.Retries != 2 || out != nil {
		t.Errorf("List = %+v, %+v, %v, want the last of three errors", out, resp, err)
	}
	if want := []time.Duration{500 * time.Millisecond, 2125 * time.Millisecond}; !slices.Equal(server.waits, want) {
		t.Errorf("waits = %v, want %v", server.waits, want)
	}

	// A body is sent again as it was.
	server = newServer(t, hangUp, answer(200, "{}"))
	body := &ParlayBookRequest{Legs: []*ParlayLegRequest{{EventID: "e1", MarketID: 1}}}
	if _, resp, err = server.client().Odds.ParlayBook(background, body, nil); err != nil || resp.Retries != 1 {
		t.Errorf("ParlayBook = %+v, %v, want an answer after one retry", resp, err)
	}
	for _, r := range server.requests() {
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" || r.body != `{"legs":[{"event_id":"e1","market_id":1}]}` {
			t.Errorf("request = %s %s %s", r.Method, r.Header.Get("Content-Type"), r.body)
		}
	}
}

func TestWithRetryKeepsWhatItDoesNotName(t *testing.T) {
	server := newServer(t, answer(503, ""), answer(503, ""), answer(503, ""), answer(503, "", "Retry-After", "2"))
	client := server.client(WithMaxRetries(10), WithRetry(RetryConfig{InitialDelay: 50 * time.Millisecond}), WithRetry(RetryConfig{MaxDelay: 120 * time.Millisecond}), WithRetry(RetryConfig{MaxRetryAfter: 1999 * time.Millisecond}))
	client.Sports.List(background)
	if want := []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 120 * time.Millisecond}; !slices.Equal(server.waits, want) {
		t.Errorf("waits = %v, want %v", server.waits, want)
	}
}

func TestNoConnection(t *testing.T) {
	_, resp, err := NewClient(WithAPIKey(testKey), WithBaseURL(deadURL), WithMaxRetries(0)).Sports.List(background)
	var failure *ConnectionError
	if !errors.As(err, &failure) || failure.Timeout || !errors.Is(err, syscall.ECONNREFUSED) || resp != nil {
		t.Errorf("List = %v, %v, want a *ConnectionError with its cause", resp, err)
	}
}

func TestTimeout(t *testing.T) {
	for _, slow := range []http.HandlerFunc{silence, halfAnswer} {
		server := newServer(t, slow)
		_, resp, err := server.client(WithTimeout(50*time.Millisecond), WithMaxRetries(1)).Sports.List(background)
		var failure *ConnectionError
		if !errors.As(err, &failure) || !failure.Timeout || !errors.Is(err, context.DeadlineExceeded) || resp != nil {
			t.Errorf("List = %v, %v, want a *ConnectionError", resp, err)
		}
		if want := "therundown: the request timed out after 50ms"; err.Error() != want {
			t.Errorf("err = %v, want %s", err, want)
		}
		if len(server.waits) != 1 {
			t.Errorf("waits = %v, want one retry", server.waits)
		}
	}
}

// The end of the caller's context ends the call at once, with the context's own error.
func TestTheContextEndsTheCall(t *testing.T) {
	var cancel context.CancelFunc
	then := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			cancel()
			next(w, r)
		}
	}
	for _, tc := range []struct {
		name    string
		answer  http.HandlerFunc
		limit   time.Duration
		retries int
		want    error
	}{
		{"before the call", silence, 0, 0, context.DeadlineExceeded},
		{"cancelled during the wait for an answer", then(silence), time.Hour, 0, context.Canceled},
		{"cancelled during the answer", then(halfAnswer), time.Hour, 0, context.Canceled},
		{"cancelled before a retry", then(answer(503, "")), time.Hour, 1, context.Canceled},
		{"a deadline during the wait for an answer", silence, 50 * time.Millisecond, 0, context.DeadlineExceeded},
		{"a deadline during the answer", halfAnswer, 50 * time.Millisecond, 0, context.DeadlineExceeded},
	} {
		server := newServer(t, tc.answer)
		client := NewClient(WithAPIKey(testKey), WithBaseURL(server.url), WithMaxRetries(tc.retries), WithRetry(RetryConfig{InitialDelay: time.Hour, MaxDelay: time.Hour}))
		var ctx context.Context
		ctx, cancel = context.WithTimeout(background, tc.limit)
		out, resp, err := client.Sports.List(ctx)
		cancel()
		if err != tc.want || out != nil || resp != nil {
			t.Errorf("%s: List = %v, %v, %v, want only %v", tc.name, out, resp, err, tc.want)
		}
		if n := len(server.requests()); tc.limit == 0 && n != 0 {
			t.Errorf("%s: %d requests were sent", tc.name, n)
		}
	}
}
