package therundown

import (
	"context"
	"errors"
	"testing"
)

func TestDoSendsTheRequestAndDecodesTheAnswer(t *testing.T) {
	server := newScripted(t, ok(sportsBody))
	client, _ := newTestClient(t, server.URL)

	var out struct {
		Sports []struct {
			SportID   int64  `json:"sport_id"`
			SportName string `json:"sport_name"`
		} `json:"sports"`
	}
	resp, err := client.Do(context.Background(), "get", "/api/v2/sports", nil, &out, WithQuery("limit", "5"), WithQuery("q", "a b&c"))
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if len(out.Sports) != 1 || out.Sports[0].SportID != 4 || out.Sports[0].SportName != "NBA" {
		t.Errorf("out = %+v", out)
	}
	if resp.StatusCode != 200 || string(resp.Body) != sportsBody {
		t.Errorf("resp = %d %s", resp.StatusCode, resp.Body)
	}

	got := server.only(t)
	if got.Method != "GET" || got.Path != "/api/v2/sports" {
		t.Errorf("request = %s %s", got.Method, got.Path)
	}
	want := [][2]string{{"limit", "5"}, {"q", "a b&c"}}
	if len(got.Query) != len(want) || got.Query[0] != want[0] || got.Query[1] != want[1] {
		t.Errorf("query = %v, want %v", got.Query, want)
	}
	if got.Header.Get("X-TheRundown-Key") != testKey {
		t.Errorf("the key header was not sent")
	}
	if len(got.Body) != 0 || got.Header.Get("Content-Type") != "" {
		t.Errorf("a GET without a body sent %q with Content-Type %q", got.Body, got.Header.Get("Content-Type"))
	}
}

func TestDoSendsABodyAsJSON(t *testing.T) {
	server := newScripted(t, ok(`{"ok":true}`))
	client, _ := newTestClient(t, server.URL)

	body := map[string]any{"legs": []map[string]any{{"event_id": "e1", "market_id": 1}}}
	resp, err := client.Do(context.Background(), "POST", "/api/v2/odds/parlay-book", body, nil)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if string(resp.Body) != `{"ok":true}` {
		t.Errorf("resp.Body = %s", resp.Body)
	}
	got := server.only(t)
	if got.Method != "POST" || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("request = %s with Content-Type %q", got.Method, got.Header.Get("Content-Type"))
	}
	if string(got.Body) != `{"legs":[{"event_id":"e1","market_id":1}]}` {
		t.Errorf("body = %s", got.Body)
	}
}

func TestDoWorksWithoutAKey(t *testing.T) {
	server := newScripted(t, ok(sportsBody))
	client, _ := newKeylessClient(t, server.URL)

	if _, err := client.Do(context.Background(), "GET", "/api/v2/sports", nil, nil); err != nil {
		t.Fatalf("Do without a key: %v", err)
	}
	if got := server.only(t); got.Header.Get("X-TheRundown-Key") != "" {
		t.Errorf("a client without a key sent a key header")
	}
}

func TestDoReturnsAPIErrorsAndRetries(t *testing.T) {
	server := newScripted(t, failure(503, `{"error":"try again"}`), failure(404, `{"error":"no such thing"}`))
	client, sleeps := newTestClient(t, server.URL)

	resp, err := client.Do(context.Background(), "GET", "/api/v2/nothing", nil, nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want a 404 *APIError", err)
	}
	if apiErr.Method != "GET" || apiErr.Path != "/api/v2/nothing" || apiErr.Message != "no such thing" {
		t.Errorf("apiErr = %+v", apiErr)
	}
	if resp == nil || resp.StatusCode != 404 || resp.Retries != 1 {
		t.Errorf("resp = %+v, want the 404 after one retry", resp)
	}
	if server.count() != 2 || len(sleeps.waits()) != 1 {
		t.Errorf("%d requests and %d waits, want 2 and 1", server.count(), len(sleeps.waits()))
	}
}

func TestDoRejectsABadMethodOrPath(t *testing.T) {
	server := newScripted(t, ok(sportsBody))
	client, _ := newTestClient(t, server.URL)

	cases := []struct{ name, method, path string }{
		{"empty method", "", "/api/v2/sports"},
		{"blank method", "  ", "/api/v2/sports"},
		{"empty path", "GET", ""},
		{"path without a slash", "GET", "api/v2/sports"},
		{"full URL", "GET", "https://example.com/api/v2/sports"},
		{"query in the path", "GET", "/api/v2/sports?limit=5"},
		{"fragment in the path", "GET", "/api/v2/sports#top"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := client.Do(context.Background(), tc.method, tc.path, nil, nil)
			if !errors.Is(err, ErrInvalidArgument) || resp != nil {
				t.Errorf("Do(%q, %q) = %v, %v; want ErrInvalidArgument", tc.method, tc.path, resp, err)
			}
		})
	}
	if server.count() != 0 {
		t.Errorf("%d requests were sent for invalid calls", server.count())
	}
}

func TestDoAcceptsAnEmptyBodyWhenNothingIsDecoded(t *testing.T) {
	server := newScripted(t, &reply{status: 204})
	client, _ := newTestClient(t, server.URL)

	resp, err := client.Do(context.Background(), "DELETE", "/api/v2/things/1", nil, nil)
	if err != nil {
		t.Fatalf("Do with an empty answer and no target: %v", err)
	}
	if resp.StatusCode != 204 || len(resp.Body) != 0 {
		t.Errorf("resp = %d with %d bytes", resp.StatusCode, len(resp.Body))
	}

	// With a target, an empty answer cannot be decoded and says so.
	var out map[string]any
	_, err = client.Do(context.Background(), "DELETE", "/api/v2/things/1", nil, &out)
	var unexpected *UnexpectedResponseError
	if !errors.As(err, &unexpected) {
		t.Errorf("Do with an empty answer and a target = %v, want an *UnexpectedResponseError", err)
	}
}
