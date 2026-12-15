package therundown

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func responseWith(headers ...string) *Response {
	h := http.Header{}
	for i := 0; i+1 < len(headers); i += 2 {
		h.Set(headers[i], headers[i+1])
	}
	return &Response{StatusCode: 200, Header: h}
}

// TestResponseNumberHeaders covers how a number is read. Which header each method reads is in
// TestResponseFromACall.
func TestResponseNumberHeaders(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		want        int64
		ok          bool
	}{
		{"a number", "1234", 1234, true},
		{"zero is a real value", "0", 0, true},
		{"a large number", "8343459254", 8343459254, true},
		{"spaces around are trimmed", "  42 ", 42, true},
		{"a negative number", "-5", -5, true},
		{"trailing letters", "12abc", 0, false},
		{"leading letters", "abc12", 0, false},
		{"blank", "   ", 0, false},
		{"a decimal", "1.5", 0, false},
		{"a plus sign", "+5", 0, false},
		{"two numbers", "1 2", 0, false},
		{"too large for an int64", "99999999999999999999", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := responseWith("X-Datapoints", tc.value).DataPoints()
			if got != tc.want || ok != tc.ok {
				t.Errorf("header %q = (%d, %v), want (%d, %v)", tc.value, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestResponseRequestIDPreference(t *testing.T) {
	cases := []struct {
		name    string
		headers []string
		want    string
	}{
		{"X-Request-Id", []string{"X-Request-Id", "a"}, "a"},
		{"CF-Ray only", []string{"CF-Ray", "b"}, "b"},
		{"both: X-Request-Id wins", []string{"CF-Ray", "b", "X-Request-Id", "a"}, "a"},
		{"neither", nil, ""},
		{"a blank X-Request-Id falls back", []string{"X-Request-Id", "  ", "CF-Ray", "b"}, "b"},
		{"trimmed", []string{"X-Request-Id", " a "}, "a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := responseWith(tc.headers...).RequestID(); got != tc.want {
				t.Errorf("RequestID() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		value string
		want  time.Duration
		ok    bool
	}{
		{"whole seconds", "5", 5 * time.Second, true},
		{"zero seconds", "0", 0, true},
		{"fractional seconds", "1.5", 1500 * time.Millisecond, true},
		{"a small fraction", "0.25", 250 * time.Millisecond, true},
		{"surrounding space", "  7 ", 7 * time.Second, true},
		{"the largest accepted number", "1000000000", 1000000000 * time.Second, true},
		{"a number above the limit", "1000000001", 0, false},
		{"an HTTP date in the future", now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second, true},
		{"an HTTP date now", now.Format(http.TimeFormat), 0, true},
		{"an HTTP date in the past", now.Add(-time.Hour).Format(http.TimeFormat), 0, true},
		{"an RFC 850 date", now.Add(2 * time.Minute).Format(time.RFC850), 2 * time.Minute, true},
		{"an ANSI C date", now.Add(30 * time.Second).Format(time.ANSIC), 30 * time.Second, true},
		{"garbage", "soon", 0, false},
		{"empty", "", 0, false},
		{"blank", "   ", 0, false},
		{"a negative number", "-5", 0, false},
		{"a negative fraction", "-0.5", 0, false},
		{"an exponent", "1e3", 0, false},
		{"a trailing dot", "5.", 0, false},
		{"a leading dot", ".5", 0, false},
		{"a plus sign", "+5", 0, false},
		{"two numbers", "5 6", 0, false},
		{"an ISO date", "2026-12-06", 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseRetryAfter(tc.value, now)
			if got != tc.want || ok != tc.ok {
				t.Errorf("parseRetryAfter(%q) = (%v, %v), want (%v, %v)", tc.value, got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestResponseRetryAfter checks that an HTTP date is measured from the present. The values
// themselves are in TestParseRetryAfter.
func TestResponseRetryAfter(t *testing.T) {
	date := time.Now().Add(30 * time.Second).UTC().Format(http.TimeFormat)
	got, ok := responseWith("Retry-After", date).RetryAfter()
	if !ok || got < 27*time.Second || got > 31*time.Second {
		t.Errorf("RetryAfter = (%v, %v), want about 30 s", got, ok)
	}
}

func TestNilResponseMethodsDoNotPanic(t *testing.T) {
	var r *Response
	if r.RequestID() != "" || r.Tier() != "" || r.DataPointsPeriod() != "" || r.DataPointsReset() != "" {
		t.Error("a text method on a nil Response returned something")
	}
	numbers := map[string]func() (int64, bool){
		"DataPoints":          r.DataPoints,
		"DataPointsUsed":      r.DataPointsUsed,
		"DataPointsRemaining": r.DataPointsRemaining,
		"DataPointsLimit":     r.DataPointsLimit,
		"RateLimit":           r.RateLimit,
		"DataDelaySeconds":    r.DataDelaySeconds,
	}
	for name, get := range numbers {
		if n, ok := get(); n != 0 || ok {
			t.Errorf("%s on a nil Response = (%d, %v)", name, n, ok)
		}
	}
	if d, ok := r.RetryAfter(); d != 0 || ok {
		t.Errorf("RetryAfter on a nil Response = (%v, %v)", d, ok)
	}
	t.Run("a zero Response, with a nil Header, does not panic", func(t *testing.T) {
		z := &Response{}
		if z.Tier() != "" || z.RequestID() != "" {
			t.Error("text method returned something")
		}
		if _, ok := z.DataPoints(); ok {
			t.Error("DataPoints reported a value")
		}
		if _, ok := z.RetryAfter(); ok {
			t.Error("RetryAfter reported a value")
		}
	})
}

func TestResponseFromACall(t *testing.T) {
	body := `{"sports":[{"sport_id":4,"sport_name":"NBA"}],"unknown_field":{"a":1}}` + "\n"
	srv := newScripted(t, &reply{body: body, header: map[string]string{
		"X-Tier":                 "ultra",
		"X-Datapoints":           "12",
		"X-Datapoints-Used":      "100",
		"X-Datapoints-Remaining": "900",
		"X-Datapoints-Limit":     "1000",
		"X-Datapoints-Period":    "daily",
		"X-Datapoints-Reset":     "2026-12-07T00:00:00Z",
		"X-Rate-Limit":           "20",
		"X-Data-Delay-Seconds":   "0",
		"X-Request-Id":           "req-77",
	}})
	c, _ := newTestClient(t, srv.URL)
	out, resp, err := c.Sports.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 || resp.Retries != 0 {
		t.Errorf("StatusCode = %d, Retries = %d", resp.StatusCode, resp.Retries)
	}
	if string(resp.Body) != body {
		t.Errorf("Body = %q, want the raw bytes as sent", resp.Body)
	}
	if resp.Tier() != "ultra" || resp.DataPointsPeriod() != "daily" || resp.RequestID() != "req-77" {
		t.Errorf("text headers: %q %q %q", resp.Tier(), resp.DataPointsPeriod(), resp.RequestID())
	}
	if got := resp.DataPointsReset(); got != "2026-12-07T00:00:00Z" {
		t.Errorf("DataPointsReset = %q", got)
	}
	checks := []struct {
		name string
		got  func() (int64, bool)
		want int64
	}{
		{"DataPoints", resp.DataPoints, 12},
		{"DataPointsUsed", resp.DataPointsUsed, 100},
		{"DataPointsRemaining", resp.DataPointsRemaining, 900},
		{"DataPointsLimit", resp.DataPointsLimit, 1000},
		{"RateLimit", resp.RateLimit, 20},
		{"DataDelaySeconds", resp.DataDelaySeconds, 0},
	}
	for _, c := range checks {
		if got, ok := c.got(); got != c.want || !ok {
			t.Errorf("%s = (%d, %v), want (%d, true)", c.name, got, ok, c.want)
		}
	}
	if len(out.GetSports()) != 1 || out.GetSports()[0].GetSportName() != "NBA" {
		t.Errorf("decoded = %+v", out)
	}
}
