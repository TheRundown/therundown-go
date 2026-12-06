package therundown

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"
)

func durations(ms ...int) []time.Duration {
	out := make([]time.Duration, len(ms))
	for i, m := range ms {
		out[i] = time.Duration(m) * time.Millisecond
	}
	return out
}

func sameDurations(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestDefaultRetries(t *testing.T) {
	ctx := context.Background()
	t.Run("two retries by default: three requests in all", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{"message":"down"}`))
		clearKeyEnv(t)
		c := NewClient(WithAPIKey(testKey), WithBaseURL(srv.URL))
		sl := useFakeTime(c)
		_, resp, err := c.Sports.List(ctx)
		if srv.count() != 3 {
			t.Errorf("server saw %d requests, want 3", srv.count())
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != 503 {
			t.Fatalf("err = %v", err)
		}
		if resp == nil || resp.Retries != 2 {
			t.Errorf("Retries = %v, want 2", resp)
		}
		if !sameDurations(sl.waits(), durations(500, 1000)) {
			t.Errorf("waits = %v, want [500ms 1s]", sl.waits())
		}
	})
	t.Run("503 then 200 succeeds and counts one retry", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		out, resp, err := c.Sports.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Retries != 1 || resp.StatusCode != 200 {
			t.Errorf("Retries = %d, StatusCode = %d", resp.Retries, resp.StatusCode)
		}
		if len(out.GetSports()) != 1 {
			t.Errorf("decoded = %+v", out)
		}
		if srv.count() != 2 || len(sl.waits()) != 1 {
			t.Errorf("requests = %d, waits = %v", srv.count(), sl.waits())
		}
	})
	t.Run("a first-try success has Retries 0 and never sleeps", func(t *testing.T) {
		srv := newScripted(t)
		c, sl := newTestClient(t, srv.URL)
		_, resp, err := c.Sports.List(ctx)
		if err != nil || resp.Retries != 0 || len(sl.waits()) != 0 {
			t.Errorf("err = %v, Retries = %d, waits = %v", err, resp.Retries, sl.waits())
		}
	})
}

func TestRetriedAndNotRetriedStatuses(t *testing.T) {
	ctx := context.Background()
	retried := []int{408, 500, 502, 503, 504}
	notRetried := []int{400, 401, 402, 403, 404, 409, 418, 422, 501, 505}
	for _, status := range retried {
		t.Run(fmt.Sprintf("%d is retried", status), func(t *testing.T) {
			srv := newScripted(t, failure(status, `{}`))
			c, sl := newTestClient(t, srv.URL, WithMaxRetries(3))
			_, resp, err := c.Sports.List(ctx)
			if err == nil {
				t.Fatal("want an error")
			}
			if srv.count() != 4 {
				t.Errorf("server saw %d requests, want 4", srv.count())
			}
			if resp == nil || resp.Retries != 3 || resp.StatusCode != status {
				t.Errorf("resp = %+v", resp)
			}
			if len(sl.waits()) != 3 {
				t.Errorf("waits = %v", sl.waits())
			}
		})
	}
	for _, status := range notRetried {
		t.Run(fmt.Sprintf("%d is not retried", status), func(t *testing.T) {
			srv := newScripted(t, failure(status, `{}`))
			c, sl := newTestClient(t, srv.URL, WithMaxRetries(3))
			_, resp, err := c.Sports.List(ctx)
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != status {
				t.Fatalf("err = %v", err)
			}
			if srv.count() != 1 || len(sl.waits()) != 0 {
				t.Errorf("requests = %d, waits = %v, want 1 and none", srv.count(), sl.waits())
			}
			if resp.Retries != 0 {
				t.Errorf("Retries = %d", resp.Retries)
			}
		})
	}
}

func TestRateLimitRetries(t *testing.T) {
	ctx := context.Background()
	t.Run("Retry-After of 1 s waits between 1 s and 1.25 s", func(t *testing.T) {
		srv := newScripted(t, failure(429, `{"error":"Rate limit exceeded"}`, "Retry-After", "1"), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		waits := sl.waits()
		if len(waits) != 1 || waits[0] < time.Second || waits[0] > 1250*time.Millisecond {
			t.Fatalf("waits = %v, want one wait from 1s to 1.25s", waits)
		}
		// With the jitter fixed at 0.5 the wait is exactly 1 s + 0.5 * 250 ms.
		if waits[0] != 1125*time.Millisecond {
			t.Errorf("wait = %v, want 1.125s", waits[0])
		}
	})
	t.Run("the jitter spans 0 to 250 ms on top of Retry-After", func(t *testing.T) {
		for _, tc := range []struct {
			random float64
			want   time.Duration
		}{{0, 2 * time.Second}, {0.5, 2125 * time.Millisecond}, {0.999999, 2*time.Second + 249999750*time.Nanosecond}} {
			srv := newScripted(t, failure(429, `{}`, "Retry-After", "2"), ok(sportsBody))
			c, sl := newTestClient(t, srv.URL)
			c.t.random = func() float64 { return tc.random }
			if _, _, err := c.Sports.List(ctx); err != nil {
				t.Fatal(err)
			}
			if got := sl.waits(); len(got) != 1 || got[0] != tc.want {
				t.Errorf("random %v: waits = %v, want %v", tc.random, got, tc.want)
			}
		}
	})
	t.Run("a fractional Retry-After", func(t *testing.T) {
		srv := newScripted(t, failure(429, `{}`, "Retry-After", "0.5"), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		if got := sl.waits(); len(got) != 1 || got[0] != 625*time.Millisecond {
			t.Errorf("waits = %v, want [625ms]", got)
		}
	})
	t.Run("Retry-After is also honoured on a 503", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`, "Retry-After", "3"), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		if got := sl.waits(); len(got) != 1 || got[0] != 3125*time.Millisecond {
			t.Errorf("waits = %v, want [3.125s]", got)
		}
	})
	t.Run("a 429 without Retry-After uses the backoff", func(t *testing.T) {
		srv := newScripted(t, failure(429, `{"error":"Rate limit exceeded"}`), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		if got := sl.waits(); !sameDurations(got, durations(500)) {
			t.Errorf("waits = %v", got)
		}
	})
	t.Run("a 429 of unknown type is retried", func(t *testing.T) {
		srv := newScripted(t, failure(429, `{}`), ok(sportsBody))
		c, _ := newTestClient(t, srv.URL)
		if _, resp, err := c.Sports.List(ctx); err != nil || resp.Retries != 1 {
			t.Errorf("err = %v", err)
		}
	})
	noRetry := map[string]*reply{
		"a daily data point limit":        failure(429, `{"error":"Daily data point limit reached"}`, "Retry-After", "1"),
		"a monthly data point limit":      failure(429, `{"error":"Monthly limit reached"}`, "Retry-After", "1"),
		"a weekly limit":                  failure(429, `{"message":"weekly limit reached"}`),
		"period daily with no text":       failure(429, `{"period":"daily"}`),
		"a Retry-After above the maximum": failure(429, `{"error":"Rate limit exceeded"}`, "Retry-After", "61"),
		"a Retry-After a day long":        failure(429, `{}`, "Retry-After", "86400"),
	}
	for name, rep := range noRetry {
		t.Run(name+" is not retried", func(t *testing.T) {
			srv := newScripted(t, rep, ok(sportsBody))
			c, sl := newTestClient(t, srv.URL)
			_, resp, err := c.Sports.List(ctx)
			if !errors.Is(err, ErrRateLimit) {
				t.Fatalf("err = %v", err)
			}
			if srv.count() != 1 || len(sl.waits()) != 0 {
				t.Errorf("requests = %d, waits = %v", srv.count(), sl.waits())
			}
			if resp == nil || resp.Retries != 0 {
				t.Errorf("resp = %+v", resp)
			}
		})
	}
	t.Run("a Retry-After equal to the maximum is retried, a longer one is not", func(t *testing.T) {
		for _, tc := range []struct {
			header  string
			retried bool
		}{{"2", true}, {"2.5", false}, {"3", false}} {
			srv := newScripted(t, failure(429, `{}`, "Retry-After", tc.header), ok(sportsBody))
			c, _ := newTestClient(t, srv.URL, WithRetry(RetryConfig{MaxRetryAfter: 2 * time.Second}))
			_, _, err := c.Sports.List(ctx)
			if tc.retried && err != nil {
				t.Errorf("Retry-After %s: err = %v, want a retry that succeeds", tc.header, err)
			}
			if !tc.retried && !errors.Is(err, ErrRateLimit) {
				t.Errorf("Retry-After %s: err = %v, want the 429", tc.header, err)
			}
		}
	})
	t.Run("a Retry-After of 60 s, the default maximum, is retried", func(t *testing.T) {
		srv := newScripted(t, failure(429, `{}`, "Retry-After", "60"), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		if got := sl.waits(); len(got) != 1 || got[0] != 60*time.Second+125*time.Millisecond {
			t.Errorf("waits = %v", got)
		}
	})
	t.Run("a longer Retry-After on a 503 is not retried either", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`, "Retry-After", "120"), ok(sportsBody))
		c, _ := newTestClient(t, srv.URL)
		_, _, err := c.Sports.List(ctx)
		if !errors.Is(err, ErrServer) || srv.count() != 1 {
			t.Errorf("err = %v, requests = %d", err, srv.count())
		}
	})
}

func TestBackoffSequence(t *testing.T) {
	ctx := context.Background()
	t.Run("with jitter 0.5 the waits are 500 ms, 1, 2, 4, 8 and 8 s", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`))
		c, sl := newTestClient(t, srv.URL, WithMaxRetries(6))
		c.Sports.List(ctx)
		want := durations(500, 1000, 2000, 4000, 8000, 8000)
		if !sameDurations(sl.waits(), want) {
			t.Errorf("waits = %v, want %v", sl.waits(), want)
		}
		if srv.count() != 7 {
			t.Errorf("requests = %d, want 7", srv.count())
		}
	})
	t.Run("with random 0 the first wait is 375 ms", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		c.t.random = func() float64 { return 0 }
		c.Sports.List(ctx)
		if got := sl.waits(); !sameDurations(got, durations(375)) {
			t.Errorf("waits = %v", got)
		}
	})
	t.Run("with random close to 1 the first wait is close to 625 ms", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		c.t.random = func() float64 { return 0.999999 }
		c.Sports.List(ctx)
		got := sl.waits()
		if len(got) != 1 || got[0] > 625*time.Millisecond || got[0] < 624*time.Millisecond {
			t.Errorf("waits = %v, want just under 625ms", got)
		}
	})
	t.Run("the cap holds with the jitter at its extremes", func(t *testing.T) {
		for random, want := range map[float64]time.Duration{0: 6 * time.Second, 0.999999: 10 * time.Second} {
			srv := newScripted(t, failure(503, `{}`))
			c, sl := newTestClient(t, srv.URL, WithMaxRetries(6))
			c.t.random = func() float64 { return random }
			c.Sports.List(ctx)
			waits := sl.waits()
			last := waits[len(waits)-1]
			if last > want || last < want-time.Millisecond {
				t.Errorf("random %v: last wait = %v, want about %v", random, last, want)
			}
		}
	})
	t.Run("WithRetry changes the base and the cap", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`))
		c, sl := newTestClient(t, srv.URL, WithMaxRetries(4), WithRetry(RetryConfig{InitialDelay: 100 * time.Millisecond, MaxDelay: 300 * time.Millisecond}))
		c.Sports.List(ctx)
		if got := sl.waits(); !sameDurations(got, durations(100, 200, 300, 300)) {
			t.Errorf("waits = %v, want [100ms 200ms 300ms 300ms]", got)
		}
	})
	t.Run("a zero RetryConfig field keeps its default", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`))
		c, sl := newTestClient(t, srv.URL, WithMaxRetries(3), WithRetry(RetryConfig{MaxDelay: time.Second}))
		c.Sports.List(ctx)
		if got := sl.waits(); !sameDurations(got, durations(500, 1000, 1000)) {
			t.Errorf("waits = %v, want [500ms 1s 1s]", got)
		}
		srv2 := newScripted(t, failure(503, `{}`))
		c2, sl2 := newTestClient(t, srv2.URL, WithMaxRetries(3), WithRetry(RetryConfig{InitialDelay: 2 * time.Second}))
		c2.Sports.List(ctx)
		if got := sl2.waits(); !sameDurations(got, durations(2000, 4000, 8000)) {
			t.Errorf("waits = %v, want [2s 4s 8s]", got)
		}
	})
	t.Run("WithRetry in two steps keeps both changes", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`))
		c, sl := newTestClient(t, srv.URL, WithMaxRetries(3), WithRetry(RetryConfig{InitialDelay: 50 * time.Millisecond}), WithRetry(RetryConfig{MaxDelay: 120 * time.Millisecond}))
		c.Sports.List(ctx)
		if got := sl.waits(); !sameDurations(got, durations(50, 100, 120)) {
			t.Errorf("waits = %v, want [50ms 100ms 120ms]", got)
		}
	})
}

func TestRetryLimits(t *testing.T) {
	ctx := context.Background()
	t.Run("WithMaxRetries(0) sends one request and never waits", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`))
		c, sl := newTestClient(t, srv.URL, WithMaxRetries(0))
		_, resp, err := c.Sports.List(ctx)
		if !errors.Is(err, ErrServer) || srv.count() != 1 || len(sl.waits()) != 0 {
			t.Errorf("err = %v, requests = %d, waits = %v", err, srv.count(), sl.waits())
		}
		if resp.Retries != 0 {
			t.Errorf("Retries = %d", resp.Retries)
		}
	})
	t.Run("WithMaxRetries(10) allows eleven requests", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`))
		c, sl := newTestClient(t, srv.URL, WithMaxRetries(10))
		c.Sports.List(ctx)
		if srv.count() != 11 || len(sl.waits()) != 10 {
			t.Errorf("requests = %d, waits = %d", srv.count(), len(sl.waits()))
		}
	})
	t.Run("after the last retry the last error comes back with its response", func(t *testing.T) {
		srv := newScripted(t,
			failure(503, `{"message":"first"}`, "X-Request-Id", "r1"),
			failure(502, `{"message":"second"}`, "X-Request-Id", "r2"),
			failure(500, `{"message":"third"}`, "X-Request-Id", "r3"),
		)
		c, _ := newTestClient(t, srv.URL)
		out, resp, err := c.Sports.List(ctx)
		if out != nil {
			t.Errorf("out = %+v, want nil", out)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("err = %v", err)
		}
		if apiErr.StatusCode != 500 || apiErr.Message != "third" || apiErr.RequestID != "r3" {
			t.Errorf("err = %+v, want the last reply", apiErr)
		}
		if resp == nil || resp.StatusCode != 500 || resp.Retries != 2 || apiErr.Response != resp {
			t.Errorf("resp = %+v", resp)
		}
		if resp.RequestID() != "r3" {
			t.Errorf("resp request id = %q", resp.RequestID())
		}
	})
	t.Run("a different failure on each attempt, then success", func(t *testing.T) {
		srv := newScripted(t, failure(500, `{}`), failure(429, `{}`, "Retry-After", "1"), ok(sportsBody))
		c, sl := newTestClient(t, srv.URL)
		_, resp, err := c.Sports.List(ctx)
		if err != nil || resp.Retries != 2 {
			t.Fatalf("err = %v", err)
		}
		if got := sl.waits(); !sameDurations(got, []time.Duration{500 * time.Millisecond, 1125 * time.Millisecond}) {
			t.Errorf("waits = %v", got)
		}
	})
}

func TestConnectionErrorsAreRetried(t *testing.T) {
	ctx := context.Background()
	t.Run("a refused connection is retried and ends as a ConnectionError", func(t *testing.T) {
		c, sl := newTestClient(t, deadURL(t))
		out, resp, err := c.Sports.List(ctx)
		var conn *ConnectionError
		if !errors.As(err, &conn) {
			t.Fatalf("err = %v (%T), want a *ConnectionError", err, err)
		}
		if conn.Timeout {
			t.Error("Timeout = true for a refused connection")
		}
		if out != nil || resp != nil {
			t.Errorf("out = %v, resp = %v, want nil", out, resp)
		}
		if got := sl.waits(); !sameDurations(got, durations(500, 1000)) {
			t.Errorf("waits = %v, want two retries", got)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			t.Error("a refused connection must not look like a context error")
		}
	})
	t.Run("a dropped connection is a ConnectionError and is retried", func(t *testing.T) {
		// The first attempt reaches a server that closes the connection without an answer.
		srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				conn.Close()
			}
		})
		c, sl := newTestClient(t, srv.URL, WithMaxRetries(1))
		_, _, err := c.Sports.List(ctx)
		var conn *ConnectionError
		if !errors.As(err, &conn) {
			t.Fatalf("err = %v, want a *ConnectionError", err)
		}
		if len(sl.waits()) != 1 {
			t.Errorf("waits = %v", sl.waits())
		}
	})
	t.Run("a connection error is not retried with WithMaxRetries(0)", func(t *testing.T) {
		c, sl := newTestClient(t, deadURL(t), WithMaxRetries(0))
		_, _, err := c.Sports.List(ctx)
		var conn *ConnectionError
		if !errors.As(err, &conn) || len(sl.waits()) != 0 {
			t.Errorf("err = %v, waits = %v", err, sl.waits())
		}
	})
}

func TestPostIsRetried(t *testing.T) {
	srv := newScripted(t, failure(503, `{}`), ok(`{}`))
	c, sl := newTestClient(t, srv.URL)
	body := &ParlayBookRequest{Legs: []*ParlayLegRequest{{EventID: "e1", MarketID: 1}, {EventID: "e2", MarketID: 2}}}
	_, resp, err := c.Odds.ParlayBook(context.Background(), body, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Retries != 1 || len(sl.waits()) != 1 {
		t.Errorf("Retries = %d, waits = %v", resp.Retries, sl.waits())
	}
	reqs := srv.requests()
	if len(reqs) != 2 {
		t.Fatalf("server saw %d requests", len(reqs))
	}
	for i, r := range reqs {
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("request %d: %s, Content-Type %q", i+1, r.Method, r.Header.Get("Content-Type"))
		}
	}
	if len(reqs[0].Body) == 0 || string(reqs[0].Body) != string(reqs[1].Body) {
		t.Errorf("the retried request body differs: %q vs %q", reqs[0].Body, reqs[1].Body)
	}
}

func TestContextCancelledDuringRetryWait(t *testing.T) {
	srv := newScripted(t, failure(503, `{}`), ok(sportsBody))
	c, sl := newTestClient(t, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	sl.onSleep = func(ctx context.Context) error {
		cancel()
		return ctx.Err()
	}
	out, resp, err := c.Sports.List(ctx)
	if err != context.Canceled {
		t.Errorf("err = %v (%T), want exactly context.Canceled", err, err)
	}
	var conn *ConnectionError
	var apiErr *APIError
	if errors.As(err, &conn) || errors.As(err, &apiErr) {
		t.Error("the error must be the context's own error")
	}
	if out != nil || resp != nil {
		t.Errorf("out = %v, resp = %v, want nil", out, resp)
	}
	if srv.count() != 1 {
		t.Errorf("server saw %d requests, want 1", srv.count())
	}
}

func TestRealSleepStopsWhenContextIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if err := sleep(ctx, time.Hour); err != context.Canceled {
		t.Errorf("sleep = %v, want context.Canceled", err)
	}
	if time.Since(start) > time.Second {
		t.Error("sleep did not return at once")
	}
	if err := sleep(context.Background(), time.Millisecond); err != nil {
		t.Errorf("sleep = %v, want nil", err)
	}
	dctx, dcancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer dcancel()
	if err := sleep(dctx, time.Hour); err != context.DeadlineExceeded {
		t.Errorf("sleep = %v, want context.DeadlineExceeded", err)
	}
}

func TestUnexpectedResponseIsNotRetried(t *testing.T) {
	ctx := context.Background()
	bodies := map[string]string{
		"invalid JSON": `{not json`,
		"empty body":   ``,
		"wrong type":   `"a string"`,
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			srv := newScripted(t, ok(body), ok(sportsBody))
			c, sl := newTestClient(t, srv.URL)
			_, _, err := c.Sports.List(ctx)
			var unexpected *UnexpectedResponseError
			if !errors.As(err, &unexpected) {
				t.Fatalf("err = %v, want an *UnexpectedResponseError", err)
			}
			if srv.count() != 1 || len(sl.waits()) != 0 {
				t.Errorf("requests = %d, waits = %v", srv.count(), sl.waits())
			}
		})
	}
}

func TestRetryDelay(t *testing.T) {
	policy := defaultRetry
	responseWithRetryAfter := func(value string) *Response {
		return &Response{Header: http.Header{"Retry-After": {value}}}
	}
	cases := []struct {
		name      string
		err       error
		attempt   int
		wantDelay time.Duration
		wantRetry bool
	}{
		{"a connection error", &ConnectionError{message: "x"}, 1, 500 * time.Millisecond, true},
		{"a wrapped connection error", fmt.Errorf("wrapped: %w", &ConnectionError{}), 2, time.Second, true},
		{"a plain error", errors.New("plain"), 1, 0, false},
		{"a context error", context.Canceled, 1, 0, false},
		{"an unexpected response", &UnexpectedResponseError{StatusCode: 200}, 1, 0, false},
		{"a 500", &APIError{StatusCode: 500}, 3, 2 * time.Second, true},
		{"a wrapped 503", fmt.Errorf("w: %w", &APIError{StatusCode: 503}), 1, 500 * time.Millisecond, true},
		{"a 404", &APIError{StatusCode: 404}, 1, 0, false},
		{"a 429 with no hint", &APIError{StatusCode: 429}, 1, 500 * time.Millisecond, true},
		{"a 429 daily", &APIError{StatusCode: 429, LimitType: RateLimitDaily}, 1, 0, false},
		{"a 429 monthly", &APIError{StatusCode: 429, LimitType: RateLimitMonthly}, 1, 0, false},
		{"a 429 rate with Retry-After 2", &APIError{StatusCode: 429, LimitType: RateLimitRate, Response: responseWithRetryAfter("2")}, 1, 2125 * time.Millisecond, true},
		{"a 429 with Retry-After beyond the maximum", &APIError{StatusCode: 429, Response: responseWithRetryAfter("61")}, 1, 0, false},
		{"a 429 with an unreadable Retry-After falls back to the backoff", &APIError{StatusCode: 429, Response: responseWithRetryAfter("later")}, 1, 500 * time.Millisecond, true},
		{"a 503 with a nil Response", &APIError{StatusCode: 503}, 2, time.Second, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			delay, retry := retryDelay(tc.err, tc.attempt, policy, 0.5)
			if retry != tc.wantRetry || delay != tc.wantDelay {
				t.Errorf("retryDelay = (%v, %v), want (%v, %v)", delay, retry, tc.wantDelay, tc.wantRetry)
			}
		})
	}
}

func TestBackoffFunction(t *testing.T) {
	policy := RetryConfig{InitialDelay: 500 * time.Millisecond, MaxDelay: 8 * time.Second}
	cases := []struct {
		attempt int
		random  float64
		want    time.Duration
	}{
		{1, 0.5, 500 * time.Millisecond},
		{2, 0.5, time.Second},
		{5, 0.5, 8 * time.Second},
		{6, 0.5, 8 * time.Second},
		{31, 0.5, 8 * time.Second},
		{32, 0.5, 8 * time.Second},
		{33, 0.5, 8 * time.Second},
		{1000, 0.5, 8 * time.Second},
		{1, 0, 375 * time.Millisecond},
		{6, 0, 6 * time.Second},
		{6, 1, 10 * time.Second},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("attempt %d random %v", tc.attempt, tc.random), func(t *testing.T) {
			if got := backoff(tc.attempt, policy, tc.random); got != tc.want {
				t.Errorf("backoff = %v, want %v", got, tc.want)
			}
		})
	}
	t.Run("an initial delay above the cap is capped", func(t *testing.T) {
		got := backoff(1, RetryConfig{InitialDelay: time.Minute, MaxDelay: time.Second}, 0.5)
		if got != time.Second {
			t.Errorf("backoff = %v, want 1s", got)
		}
	})
}
