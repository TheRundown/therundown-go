package therundown

import (
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestAStatusIsAtMostOneKindOfError(t *testing.T) {
	kinds := map[error][2]int{
		ErrBadRequest:       {400, 400},
		ErrAuthentication:   {401, 401},
		ErrPermissionDenied: {403, 403},
		ErrNotFound:         {404, 404},
		ErrRateLimit:        {429, 429},
		ErrServer:           {500, 599},
		ErrInvalidArgument:  {},
		ErrMissingAPIKey:    {},
	}
	for status := 300; status <= 600; status++ {
		for kind, statuses := range kinds {
			if got, want := errors.Is(&APIError{StatusCode: status}, kind), status >= statuses[0] && status <= statuses[1]; got != want {
				t.Errorf("%d is %q: %v, want %v", status, kind, got, want)
			}
		}
	}
}

func TestWhatAnAPIErrorSays(t *testing.T) {
	const redirect = "the API answered with a redirect, which the client does not follow"
	const plan = `{"feature":"futures","required_tier":"ultra","earliest_available_date":"2026-01-02","history_days_limit":30.0,"upgrade_url":"/pricing"}`
	const limit = `{"error":"Rate limit exceeded","limit":9007199254740993,"used":2.9}`
	for _, tc := range []struct {
		status int
		body   string
		want   APIError
	}{
		{400, `{"message":"one","error":"two","code":"three"}`, APIError{Message: "one", Code: "three"}},
		{400, `{"message":"","error":"two"}`, APIError{Message: "two"}},
		{400, `{"message":42,"error":"two"}`, APIError{Message: "two"}},
		// Without either, and in a body that is no object, the status speaks.
		{404, `{}`, APIError{Message: "Not Found"}},
		{400, `["x"]`, APIError{Message: "Bad Request"}},
		{502, `<html>bad gateway</html>`, APIError{Message: "Bad Gateway"}},
		{599, ``, APIError{Message: "HTTP 599"}},
		{300, ``, APIError{Message: redirect}},
		{399, ``, APIError{Message: redirect}},
		// Some fields belong to one status.
		{403, plan, APIError{Message: "Forbidden", Feature: "futures", RequiredTier: "ultra", EarliestAvailableDate: "2026-01-02", HistoryDaysLimit: 30, UpgradeURL: "https://therundown.io/pricing"}},
		{402, plan, APIError{Message: "Payment Required", UpgradeURL: "https://therundown.io/pricing"}},
		{403, `{"upgrade_url":"https://example.com/plans","history_days_limit":"30"}`, APIError{Message: "Forbidden", UpgradeURL: "https://example.com/plans"}},
		{429, limit, APIError{Message: "Rate limit exceeded", LimitType: RateLimitRate, RetryAfter: 2 * time.Second, Limit: 9007199254740993, Used: 2}},
		{503, limit, APIError{Message: "Rate limit exceeded"}},
	} {
		resp := &Response{StatusCode: tc.status, Header: http.Header{"Retry-After": {"2"}, "X-Request-Id": {"req-9"}}, Body: []byte(tc.body)}
		want := &tc.want
		want.StatusCode, want.Method, want.Path, want.RequestID, want.Response = tc.status, "GET", "/x", "req-9", resp
		if got := errorFromResponse(resp, "GET", "/x"); !reflect.DeepEqual(got, want) {
			t.Errorf("%d %s:\n got %+v\nwant %+v", tc.status, tc.body, got, want)
		}
	}
}

func TestWhichLimitA429Reports(t *testing.T) {
	for _, tc := range []struct {
		body, retryAfter string
		want             RateLimitType
	}{
		{`{"error":"DAILY rate limit"}`, "1", RateLimitDaily},
		{`{"message":"daily limit"}`, "", RateLimitDaily},
		{`{"period":"Daily"}`, "", RateLimitDaily},
		{`{"error":"Monthly rate limit"}`, "1", RateLimitMonthly},
		{`{"error":"weekly limit"}`, "", RateLimitMonthly},
		{`{"period":"monthly"}`, "", RateLimitMonthly},
		{`{"period":"weekly"}`, "", RateLimitMonthly},
		{`{"error":"Rate limit exceeded"}`, "", RateLimitRate},
		{`{}`, "5", RateLimitRate},
		{`{}`, "6", RateLimitUnknown},
		{`{"error":"slow down"}`, "", RateLimitUnknown},
	} {
		resp := &Response{StatusCode: 429, Header: http.Header{"Retry-After": {tc.retryAfter}}, Body: []byte(tc.body)}
		if got := errorFromResponse(resp, "GET", "/x").LimitType; got != tc.want {
			t.Errorf("%s with Retry-After %q: LimitType = %q, want %q", tc.body, tc.retryAfter, got, tc.want)
		}
	}
}

func TestAnAPIErrorNamesTheRequest(t *testing.T) {
	const body = `{"message":"no such event"}`
	server := newServer(t, answer(404, body), answer(404, body, "CF-Ray", "ray-1"))
	client := server.client()
	const text = "therundown: HTTP 404 from GET /api/v2/events/a%2Fb: no such event"
	for _, want := range []string{text, text + " (request id ray-1)"} {
		out, resp, err := client.Events.Get(background, "a/b", &EventsGetParams{OddsFormat: "decimal"})
		var refusal *APIError
		if !errors.As(err, &refusal) || err.Error() != want || refusal.Response != resp || string(resp.Body) != body || out != nil {
			t.Errorf("Get = %+v, %+v, %v\nwant %s", out, resp, err, want)
		}
	}
}

func TestAnAnswerThatCannotBeRead(t *testing.T) {
	for body, want := range map[string]string{
		" \n":         "an empty body",
		"<html>":      "a body that is not JSON",
		`{"sports":`:  "a body that is not JSON",
		`"some text"`: "a body this version of the package cannot read: json: ",
	} {
		server := newServer(t, answer(200, body))
		out, resp, err := server.client().Sports.List(background)
		var unexpected *UnexpectedResponseError
		if !errors.As(err, &unexpected) || !strings.HasPrefix(err.Error(), "therundown: the API answered with "+want) || out != nil {
			t.Errorf("%q: List = %+v, %v, want %s", body, out, err, want)
			continue
		}
		if unexpected.StatusCode != 200 || unexpected.Response != resp || string(resp.Body) != body || len(server.waits) != 0 {
			t.Errorf("%q: response = %+v after the waits %v", body, resp, server.waits)
		}
		if cause := errors.Unwrap(err); (cause == nil) != (want == "an empty body") {
			t.Errorf("%q: cause = %v", body, cause)
		}
	}
	out, _, err := newServer(t, answer(200, "null")).client().Sports.List(background)
	if err != nil || len(out.GetSports()) != 0 {
		t.Errorf("null: List = %+v, %v, want an empty result", out, err)
	}
}
