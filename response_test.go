package therundown

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

// describe reads every figure of a response.
func describe(r *Response) string {
	out := fmt.Sprintf("%q", []string{r.RequestID(), r.Tier(), r.DataPointsPeriod(), r.DataPointsReset()})
	for _, figure := range []func() (int64, bool){r.DataPoints, r.DataPointsUsed, r.DataPointsRemaining, r.DataPointsLimit, r.RateLimit, r.DataDelaySeconds} {
		if n, ok := figure(); ok {
			out += fmt.Sprint(" ", n)
		} else if n == 0 {
			out += " none"
		}
	}
	return out
}

func TestResponseFigures(t *testing.T) {
	const nothing = `["" "" "" ""] none none none none none none`
	header := func(values ...string) *Response {
		h := http.Header{}
		for i := 0; i < len(values); i += 2 {
			h.Set(values[i], values[i+1])
		}
		return &Response{Header: h}
	}
	for _, tc := range []struct {
		response *Response
		want     string
	}{
		{nil, nothing},
		{&Response{}, nothing},
		{header("X-Request-Id", " ", "X-Tier", " ", "X-Datapoints", "", "X-Datapoints-Used", "12abc", "X-Datapoints-Remaining", "1.5", "X-Datapoints-Limit", "+5", "X-Rate-Limit", "1 2", "X-Data-Delay-Seconds", "99999999999999999999"), nothing},
		{header("X-Request-Id", " ", "CF-Ray", "ray-7"), `["ray-7" "" "" ""] none none none none none none`},
		{header("X-Request-Id", "req-7", "CF-Ray", "ray-7", "X-Tier", " ultra ", "X-Datapoints-Period", "daily", "X-Datapoints-Reset", "2026-12-07T00:00:00Z",
			"X-Datapoints", "0", "X-Datapoints-Used", "8343459254", "X-Datapoints-Remaining", "-5", "X-Datapoints-Limit", "1000", "X-Rate-Limit", " 20 ", "X-Data-Delay-Seconds", "300"),
			`["req-7" "ultra" "daily" "2026-12-07T00:00:00Z"] 0 8343459254 -5 1000 20 300`},
	} {
		if got := describe(tc.response); got != tc.want {
			t.Errorf("response = %s\n    want %s", got, tc.want)
		}
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	const no = -1
	for value, want := range map[string]time.Duration{
		"0":                             0,
		" 1.5 ":                         1500 * time.Millisecond,
		"1000000000":                    1000000000 * time.Second,
		"1000000001":                    no,
		"Sun, 06 Dec 2026 12:01:30 GMT": 90 * time.Second,
		"Sun, 06 Dec 2026 11:00:00 GMT": 0,
		"":                              no,
		"soon":                          no,
		"-5":                            no,
		"+5":                            no,
		"1e3":                           no,
		"5.":                            no,
		".5":                            no,
		"5 6":                           no,
		"2026-12-06":                    no,
	} {
		wait, ok := parseRetryAfter(value, now)
		if !ok && wait == 0 {
			wait = no
		}
		if wait != want {
			t.Errorf("Retry-After %q = %v, want %v", value, wait, want)
		}
	}

	// A date is measured from now.
	date := time.Now().Add(time.Hour).UTC().Format(http.TimeFormat)
	if wait, ok := (&Response{Header: http.Header{"Retry-After": {date}}}).RetryAfter(); !ok || wait < 59*time.Minute || wait > time.Hour {
		t.Errorf("RetryAfter = %v, %v, want about an hour", wait, ok)
	}
	if wait, ok := (*Response)(nil).RetryAfter(); wait != 0 || ok {
		t.Errorf("RetryAfter of no response = %v, %v", wait, ok)
	}
}
