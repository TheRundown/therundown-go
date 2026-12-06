package therundown

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// apiErrorFor makes one call that gets the given reply and returns the *APIError and Response.
// Retries are off, so the reply is the only request.
func apiErrorFor(t *testing.T, rep *reply) (*APIError, *Response) {
	t.Helper()
	srv := newScripted(t, rep)
	c, _ := newTestClient(t, srv.URL, WithMaxRetries(0))
	_, resp, err := c.Events.Get(context.Background(), "evt-1", nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("err = %v (%T), want an *APIError", err, err)
	}
	if srv.count() != 1 {
		t.Fatalf("server saw %d requests, want 1", srv.count())
	}
	return apiErr, resp
}

func TestStatusMapsToErrValue(t *testing.T) {
	all := []error{ErrBadRequest, ErrAuthentication, ErrPermissionDenied, ErrNotFound, ErrRateLimit, ErrServer}
	cases := []struct {
		status int
		want   error
	}{
		{400, ErrBadRequest},
		{401, ErrAuthentication},
		{403, ErrPermissionDenied},
		{404, ErrNotFound},
		{429, ErrRateLimit},
		{500, ErrServer},
		{502, ErrServer},
		{503, ErrServer},
		{599, ErrServer},
		{402, nil},
		{409, nil},
		{418, nil},
		{422, nil},
		{302, nil},
		{499, nil},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("status %d", tc.status), func(t *testing.T) {
			apiErr, resp := apiErrorFor(t, failure(tc.status, `{}`))
			if apiErr.StatusCode != tc.status || resp.StatusCode != tc.status {
				t.Errorf("StatusCode = %d, response %d, want %d", apiErr.StatusCode, resp.StatusCode, tc.status)
			}
			for _, target := range all {
				got := errors.Is(apiErr, target)
				if want := target == tc.want; got != want {
					t.Errorf("errors.Is(err, %q) = %v, want %v", target, got, want)
				}
			}
			if errors.Is(apiErr, ErrInvalidArgument) || errors.Is(apiErr, ErrMissingAPIKey) {
				t.Error("an API error must not match the argument errors")
			}
		})
	}
	t.Run("errors.Is works through wrapping", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(404, `{}`))
		wrapped := errors.Join(errors.New("context"), apiErr)
		if !errors.Is(wrapped, ErrNotFound) {
			t.Error("a wrapped 404 does not match ErrNotFound")
		}
	})
}

func TestAPIErrorFields(t *testing.T) {
	t.Run("errors.As gives method, path, status and the response", func(t *testing.T) {
		srv := newScripted(t, failure(404, `{"message":"no such event","code":"event_not_found"}`, "X-Request-Id", "req-9", "X-Tier", "pro"))
		c, _ := newTestClient(t, srv.URL, WithMaxRetries(0))
		params := &EventsGetParams{OddsFormat: "decimal"}
		out, resp, err := c.Events.Get(context.Background(), "evt-1", params)
		if out != nil {
			t.Errorf("out = %+v, want nil on error", out)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("err = %v", err)
		}
		if apiErr.Method != "GET" || apiErr.Path != "/api/v2/events/evt-1" {
			t.Errorf("Method/Path = %s %s", apiErr.Method, apiErr.Path)
		}
		if strings.Contains(apiErr.Path, "?") || strings.Contains(apiErr.Path, "odds_format") {
			t.Errorf("Path %q holds the query string", apiErr.Path)
		}
		if apiErr.Code != "event_not_found" || apiErr.Message != "no such event" || apiErr.RequestID != "req-9" {
			t.Errorf("fields = %+v", apiErr)
		}
		if apiErr.Response != resp {
			t.Error("APIError.Response is not the response the call returned")
		}
		if resp.Tier() != "pro" {
			t.Errorf("Tier = %q", resp.Tier())
		}
	})
	t.Run("a POST error carries the POST method and no query string in Path", func(t *testing.T) {
		srv := newScripted(t, failure(400, `{"error":"bad legs"}`))
		c, _ := newTestClient(t, srv.URL, WithMaxRetries(0))
		body := &ParlayBookRequest{Legs: []*ParlayLegRequest{{EventID: "e", MarketID: 1}}}
		_, _, err := c.Odds.ParlayBook(context.Background(), body, &OddsParlayBookParams{AffiliateIDs: []int64{1, 2}})
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatal(err)
		}
		if apiErr.Method != "POST" || apiErr.Path != "/api/v2/odds/parlay-book" {
			t.Errorf("Method/Path = %s %s", apiErr.Method, apiErr.Path)
		}
	})
	t.Run("an escaped path argument shows in Path as sent", func(t *testing.T) {
		srv := newScripted(t, failure(404, `{}`))
		c, _ := newTestClient(t, srv.URL, WithMaxRetries(0))
		_, _, err := c.Events.Get(context.Background(), "a/b", nil)
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.Path != "/api/v2/events/a%2Fb" {
			t.Errorf("err = %v", err)
		}
	})
}

func TestAPIErrorMessage(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"message wins over error", 400, `{"message":"from message","error":"from error"}`, "from message"},
		{"error is used when message is missing", 400, `{"error":"from error"}`, "from error"},
		{"error is used when message is empty", 400, `{"message":"","error":"from error"}`, "from error"},
		{"error is used when message is not a string", 400, `{"message":42,"error":"from error"}`, "from error"},
		{"the status text when the body has neither", 404, `{}`, "Not Found"},
		{"the status text for an empty body", 500, ``, "Internal Server Error"},
		{"the status text for a body that is not an object", 400, `["x"]`, "Bad Request"},
		{"HTTP n for a status with no standard text", 599, ``, "HTTP 599"},
		{"a redirect says it is not followed", 302, ``, "the API answered with a redirect, which the client does not follow"},
		{"418 has standard text", 418, `{}`, "I'm a teapot"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			apiErr, _ := apiErrorFor(t, failure(tc.status, tc.body))
			if apiErr.Message != tc.want {
				t.Errorf("Message = %q, want %q", apiErr.Message, tc.want)
			}
		})
	}
}

func TestAPIErrorRequestID(t *testing.T) {
	cases := []struct {
		name    string
		headers []string
		want    string
	}{
		{"X-Request-Id", []string{"X-Request-Id", "req-1"}, "req-1"},
		{"CF-Ray when there is no X-Request-Id", []string{"CF-Ray", "ray-1"}, "ray-1"},
		{"X-Request-Id wins over CF-Ray", []string{"CF-Ray", "ray-1", "X-Request-Id", "req-1"}, "req-1"},
		{"neither header", nil, ""},
		{"an empty X-Request-Id falls to CF-Ray", []string{"X-Request-Id", "", "CF-Ray", "ray-2"}, "ray-2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			apiErr, resp := apiErrorFor(t, failure(500, `{}`, tc.headers...))
			if apiErr.RequestID != tc.want || resp.RequestID() != tc.want {
				t.Errorf("RequestID = %q / %q, want %q", apiErr.RequestID, resp.RequestID(), tc.want)
			}
		})
	}
}

func TestNonJSONErrorBodyIsKept(t *testing.T) {
	html := "<html><body><h1>502 Bad Gateway</h1></body></html>"
	apiErr, resp := apiErrorFor(t, &reply{status: 502, body: html, header: map[string]string{"Content-Type": "text/html"}})
	if string(resp.Body) != html {
		t.Errorf("Response.Body = %q, want the HTML kept", resp.Body)
	}
	if apiErr.Message != "Bad Gateway" {
		t.Errorf("Message = %q, want the status text", apiErr.Message)
	}
	if apiErr.Code != "" || apiErr.UpgradeURL != "" {
		t.Errorf("fields were invented from HTML: %+v", apiErr)
	}
}

func TestForbiddenFields(t *testing.T) {
	t.Run("all the 403 fields", func(t *testing.T) {
		body := `{"message":"Your plan does not include this","code":"tier_required","feature":"futures","required_tier":"ultra","earliest_available_date":"2026-01-02","history_days_limit":30,"upgrade_url":"/pricing"}`
		apiErr, _ := apiErrorFor(t, failure(403, body))
		if apiErr.Feature != "futures" || apiErr.RequiredTier != "ultra" ||
			apiErr.EarliestAvailableDate != "2026-01-02" || apiErr.HistoryDaysLimit != 30 {
			t.Errorf("fields = %+v", apiErr)
		}
		if apiErr.UpgradeURL != "https://therundown.io/pricing" {
			t.Errorf("UpgradeURL = %q", apiErr.UpgradeURL)
		}
		if apiErr.Code != "tier_required" {
			t.Errorf("Code = %q", apiErr.Code)
		}
	})
	t.Run("an absolute upgrade URL is kept", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(403, `{"upgrade_url":"https://billing.example.com/upgrade?plan=ultra"}`))
		if apiErr.UpgradeURL != "https://billing.example.com/upgrade?plan=ultra" {
			t.Errorf("UpgradeURL = %q", apiErr.UpgradeURL)
		}
	})
	t.Run("an upgrade URL on another status is read too", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(402, `{"upgrade_url":"/billing"}`))
		if apiErr.UpgradeURL != "https://therundown.io/billing" {
			t.Errorf("UpgradeURL = %q", apiErr.UpgradeURL)
		}
	})
	t.Run("the 403 fields are not read on other statuses", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(404, `{"feature":"futures","required_tier":"ultra","history_days_limit":30}`))
		if apiErr.Feature != "" || apiErr.RequiredTier != "" || apiErr.HistoryDaysLimit != 0 {
			t.Errorf("fields = %+v", apiErr)
		}
	})
	t.Run("history_days_limit as a decimal, a string and a huge number", func(t *testing.T) {
		cases := map[string]int64{
			`{"history_days_limit":30.0}`:             30,
			`{"history_days_limit":"30"}`:             0,
			`{"history_days_limit":9007199254740993}`: 9007199254740993,
			`{"history_days_limit":null}`:             0,
		}
		for body, want := range cases {
			apiErr, _ := apiErrorFor(t, failure(403, body))
			if apiErr.HistoryDaysLimit != want {
				t.Errorf("%s: HistoryDaysLimit = %d, want %d", body, apiErr.HistoryDaysLimit, want)
			}
		}
	})
}

func TestRateLimitClassification(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		headers []string
		want    RateLimitType
	}{
		{"daily in the error text", `{"error":"Daily data point limit reached"}`, nil, RateLimitDaily},
		{"daily in the message text", `{"message":"daily limit"}`, nil, RateLimitDaily},
		{"daily is matched in any case", `{"error":"DAILY LIMIT"}`, nil, RateLimitDaily},
		{"monthly in the text", `{"error":"Monthly data point limit reached"}`, nil, RateLimitMonthly},
		{"weekly in the text", `{"error":"weekly quota used"}`, nil, RateLimitMonthly},
		{"period daily", `{"error":"limit","period":"daily"}`, nil, RateLimitDaily},
		{"period monthly", `{"error":"limit","period":"monthly"}`, nil, RateLimitMonthly},
		{"period weekly", `{"error":"limit","period":"weekly"}`, nil, RateLimitMonthly},
		{"period is matched in any case", `{"period":"Daily"}`, nil, RateLimitDaily},
		{"rate limit in the text", `{"error":"Rate limit exceeded"}`, nil, RateLimitRate},
		{"daily beats a short Retry-After", `{"error":"daily limit"}`, []string{"Retry-After", "1"}, RateLimitDaily},
		{"daily beats the rate limit words", `{"error":"daily rate limit"}`, nil, RateLimitDaily},
		{"Retry-After of 5 s with no other hint is a rate limit", `{}`, []string{"Retry-After", "5"}, RateLimitRate},
		{"Retry-After of 1 s with an empty body", ``, []string{"Retry-After", "1"}, RateLimitRate},
		{"Retry-After of 0 s is a rate limit", `{}`, []string{"Retry-After", "0"}, RateLimitRate},
		{"Retry-After of 6 s with no hint is unknown", `{}`, []string{"Retry-After", "6"}, RateLimitUnknown},
		{"nothing at all is unknown", `{}`, nil, RateLimitUnknown},
		{"an unrelated text is unknown", `{"error":"slow down"}`, nil, RateLimitUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			apiErr, _ := apiErrorFor(t, failure(429, tc.body, tc.headers...))
			if apiErr.LimitType != tc.want {
				t.Errorf("LimitType = %q, want %q", apiErr.LimitType, tc.want)
			}
		})
	}
	t.Run("RetryAfter, Limit and Used", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(429, `{"error":"Rate limit exceeded","limit":10,"used":11}`, "Retry-After", "2"))
		if apiErr.RetryAfter != 2*time.Second || apiErr.Limit != 10 || apiErr.Used != 11 {
			t.Errorf("RetryAfter = %v, Limit = %d, Used = %d", apiErr.RetryAfter, apiErr.Limit, apiErr.Used)
		}
	})
	t.Run("a fractional Retry-After", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(429, `{}`, "Retry-After", "1.5"))
		if apiErr.RetryAfter != 1500*time.Millisecond {
			t.Errorf("RetryAfter = %v", apiErr.RetryAfter)
		}
	})
	t.Run("no Retry-After gives 0 and limit figures stay 0", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(429, `{"error":"Rate limit exceeded"}`))
		if apiErr.RetryAfter != 0 || apiErr.Limit != 0 || apiErr.Used != 0 {
			t.Errorf("fields = %+v", apiErr)
		}
	})
	t.Run("limit figures as decimals", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(429, `{"limit":1000000.0,"used":2.9}`))
		if apiErr.Limit != 1000000 || apiErr.Used != 2 {
			t.Errorf("Limit = %d, Used = %d", apiErr.Limit, apiErr.Used)
		}
	})
	t.Run("the 429 fields are not set on other statuses", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(503, `{"limit":5,"used":6,"period":"daily"}`, "Retry-After", "2"))
		if apiErr.LimitType != "" || apiErr.RetryAfter != 0 || apiErr.Limit != 0 || apiErr.Used != 0 {
			t.Errorf("fields = %+v", apiErr)
		}
	})
}

func TestAPIErrorString(t *testing.T) {
	t.Run("without a request id", func(t *testing.T) {
		e := &APIError{StatusCode: 403, Method: "GET", Path: "/api/v2/sports/4/futures", Message: "Upgrade required"}
		want := "therundown: HTTP 403 from GET /api/v2/sports/4/futures: Upgrade required"
		if got := e.Error(); got != want {
			t.Errorf("Error() = %q, want %q", got, want)
		}
	})
	t.Run("with a request id", func(t *testing.T) {
		e := &APIError{StatusCode: 500, Method: "POST", Path: "/api/v2/odds/parlay-book", Message: "boom", RequestID: "abc-123"}
		want := "therundown: HTTP 500 from POST /api/v2/odds/parlay-book: boom (request id abc-123)"
		if got := e.Error(); got != want {
			t.Errorf("Error() = %q, want %q", got, want)
		}
	})
	t.Run("from a real call", func(t *testing.T) {
		apiErr, _ := apiErrorFor(t, failure(404, `{"message":"no such event"}`, "CF-Ray", "8a1b2c-IAD"))
		want := "therundown: HTTP 404 from GET /api/v2/events/evt-1: no such event (request id 8a1b2c-IAD)"
		if got := apiErr.Error(); got != want {
			t.Errorf("Error() = %q, want %q", got, want)
		}
	})
}

func TestAPIErrorIs(t *testing.T) {
	e := &APIError{StatusCode: 404}
	if !e.Is(ErrNotFound) || e.Is(ErrServer) || e.Is(context.Canceled) || e.Is(nil) {
		t.Error("Is gave a wrong answer for a 404")
	}
	if !(&APIError{StatusCode: 500}).Is(ErrServer) || !(&APIError{StatusCode: 599}).Is(ErrServer) {
		t.Error("500 and 599 must match ErrServer")
	}
	if (&APIError{StatusCode: 600}).Is(ErrServer) || (&APIError{StatusCode: 499}).Is(ErrServer) {
		t.Error("600 and 499 must not match ErrServer")
	}
}

func TestOtherErrorTypes(t *testing.T) {
	t.Run("ConnectionError", func(t *testing.T) {
		cause := errors.New("boom")
		e := &ConnectionError{message: "therundown: could not reach the API: boom", cause: cause}
		if e.Error() != "therundown: could not reach the API: boom" || e.Unwrap() != cause || !errors.Is(e, cause) {
			t.Errorf("ConnectionError = %v", e)
		}
	})
	t.Run("UnexpectedResponseError", func(t *testing.T) {
		cause := errors.New("bad json")
		e := &UnexpectedResponseError{StatusCode: 200, message: "therundown: nope", cause: cause}
		if e.Error() != "therundown: nope" || e.Unwrap() != cause || !errors.Is(e, cause) {
			t.Errorf("UnexpectedResponseError = %v", e)
		}
		if (&UnexpectedResponseError{}).Unwrap() != nil {
			t.Error("Unwrap of an error with no cause must be nil")
		}
	})
}
