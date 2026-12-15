package therundown

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// header names as the Go server stores them after canonicalising.
const keyHeaderCanonical = "X-Therundown-Key"

func TestAPIKeySources(t *testing.T) {
	cases := []struct {
		name       string
		env1, env2 string // THERUNDOWN_API_KEY, RUNDOWN_KEY
		opts       []Option
		want       string
	}{
		{"from WithAPIKey", "", "", []Option{WithAPIKey("opt-key")}, "opt-key"},
		{"from THERUNDOWN_API_KEY", "env-one", "", nil, "env-one"},
		{"from RUNDOWN_KEY", "", "env-two", nil, "env-two"},
		{"THERUNDOWN_API_KEY comes before RUNDOWN_KEY", "env-one", "env-two", nil, "env-one"},
		{"WithAPIKey wins over both variables", "env-one", "env-two", []Option{WithAPIKey("opt-key")}, "opt-key"},
		{"whitespace around an option key is trimmed", "", "", []Option{WithAPIKey("  \t padded-key \n ")}, "padded-key"},
		{"whitespace around an environment key is trimmed", "  env-one \n", "", nil, "env-one"},
		{"a blank THERUNDOWN_API_KEY falls through to RUNDOWN_KEY", "   ", "env-two", nil, "env-two"},
		{"no key anywhere", "", "", nil, ""},
		{"a Latin-1 character is allowed", "", "", []Option{WithAPIKey("café-key")}, "café-key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("THERUNDOWN_API_KEY", tc.env1)
			t.Setenv("RUNDOWN_KEY", tc.env2)
			srv := newScripted(t, ok(sportsBody))
			c := NewClient(append([]Option{WithBaseURL(srv.URL)}, tc.opts...)...)
			if got := c.HasAPIKey(); got != (tc.want != "") {
				t.Errorf("HasAPIKey() = %v, want %v", got, tc.want != "")
			}
			if _, _, err := c.Sports.List(context.Background()); err != nil {
				t.Fatal(err)
			}
			req := srv.only(t)
			got := req.Header.Values(keyHeaderCanonical)
			if tc.want == "" {
				if len(got) != 0 {
					t.Errorf("key header = %q, want none", got)
				}
				return
			}
			if len(got) != 1 || got[0] != tc.want {
				t.Errorf("key header = %q, want exactly %q", got, tc.want)
			}
		})
	}
}

func TestInvalidAPIKeyFailsTheCallAndSendsNothing(t *testing.T) {
	keys := map[string]string{
		"empty":                "",
		"blank":                "  \t ",
		"control character":    "abc\x01def",
		"line break inside":    "abc\ndef",
		"DEL":                  "abc\x7fdef",
		"rune above U+00FF":    "abcĀ",
		"emoji":                "key\U0001F600",
		"tab inside the key":   "abc\tdef",
		"carriage return only": "abc\rdef",
	}
	for name, key := range keys {
		t.Run("option: "+name, func(t *testing.T) {
			clearKeyEnv(t)
			srv := newScripted(t)
			c := NewClient(WithAPIKey(key), WithBaseURL(srv.URL))
			if c.HasAPIKey() {
				t.Error("HasAPIKey() = true for an invalid key")
			}
			_, _, err := c.Sports.List(context.Background())
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("err = %v, want ErrInvalidArgument", err)
			}
			if errors.Is(err, ErrMissingAPIKey) {
				t.Error("an invalid key must not be reported as a missing key")
			}
			if n := srv.count(); n != 0 {
				t.Errorf("server saw %d requests, want 0", n)
			}
		})
	}
	t.Run("a per-call invalid key fails that call only", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL)
		_, _, err := c.Sports.List(context.Background(), WithAPIKey(""))
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("err = %v, want ErrInvalidArgument", err)
		}
		if n := srv.count(); n != 0 {
			t.Fatalf("server saw %d requests after the invalid call", n)
		}
		if _, _, err := c.Sports.List(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := srv.only(t).Header.Get(keyHeaderCanonical); got != testKey {
			t.Errorf("key = %q, want the client's key", got)
		}
	})
	t.Run("an invalid environment key names the variable", func(t *testing.T) {
		t.Setenv("THERUNDOWN_API_KEY", "bad\x01key")
		t.Setenv("RUNDOWN_KEY", "good-key")
		srv := newScripted(t)
		c := NewClient(WithBaseURL(srv.URL))
		if c.HasAPIKey() {
			t.Error("HasAPIKey() = true")
		}
		_, _, err := c.Sports.List(context.Background())
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("err = %v, want ErrInvalidArgument", err)
		}
		if !strings.Contains(err.Error(), "THERUNDOWN_API_KEY") {
			t.Errorf("error %q does not name the variable", err)
		}
		if strings.Contains(err.Error(), "bad\x01key") {
			t.Error("error repeats the key")
		}
		if srv.count() != 0 {
			t.Error("a request was sent")
		}
	})
	t.Run("an invalid RUNDOWN_KEY is reported when it is the one in use", func(t *testing.T) {
		t.Setenv("THERUNDOWN_API_KEY", "")
		t.Setenv("RUNDOWN_KEY", "badĀkey")
		c := NewClient(WithBaseURL("http://127.0.0.1:1"))
		_, _, err := c.Sports.List(context.Background())
		if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "RUNDOWN_KEY") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestMissingAPIKey(t *testing.T) {
	ctx := context.Background()
	t.Run("a call that needs a key returns ErrMissingAPIKey and sends nothing", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newKeylessClient(t, srv.URL)
		if c.HasAPIKey() {
			t.Fatal("HasAPIKey() = true with no key")
		}
		_, resp, err := c.Events.Get(ctx, "evt-1", nil)
		if !errors.Is(err, ErrMissingAPIKey) {
			t.Fatalf("err = %v, want ErrMissingAPIKey", err)
		}
		if resp != nil {
			t.Errorf("resp = %+v, want nil", resp)
		}
		if srv.count() != 0 {
			t.Errorf("server saw %d requests", srv.count())
		}
	})
	t.Run("a per-call key makes the call possible", func(t *testing.T) {
		srv := newScripted(t, ok(`{}`))
		c, _ := newKeylessClient(t, srv.URL)
		if _, _, err := c.Events.Get(ctx, "evt-1", nil, WithAPIKey("call-key")); err != nil {
			t.Fatal(err)
		}
		if got := srv.only(t).Header.Get(keyHeaderCanonical); got != "call-key" {
			t.Errorf("key = %q", got)
		}
		if _, _, err := c.Events.Get(ctx, "evt-1", nil); !errors.Is(err, ErrMissingAPIKey) {
			t.Errorf("the per-call key leaked into the next call: %v", err)
		}
	})
	keyless := map[string]func(c *Client) error{
		"Sports.List":          func(c *Client) error { return errOf(c.Sports.List(ctx)) },
		"Reference.Affiliates": func(c *Client) error { return errOf(c.Reference.Affiliates(ctx, nil)) },
		"Public.Odds":          func(c *Client) error { return errOf(c.Public.Odds(ctx, 4, nil)) },
	}
	for name, call := range keyless {
		t.Run(name+" works without a key and sends none", func(t *testing.T) {
			for _, opts := range [][]Option{nil, {WithQueryAuth()}} {
				srv := newScripted(t, ok(`{}`))
				c, _ := newKeylessClient(t, srv.URL, opts...)
				if err := call(c); err != nil {
					t.Fatal(err)
				}
				req := srv.only(t)
				if len(req.values("key")) != 0 || len(req.Header.Values(keyHeaderCanonical)) != 0 {
					t.Errorf("a key was sent: query %q header %q", req.RawQuery, req.Header)
				}
			}
		})
	}
}

func TestAuthMode(t *testing.T) {
	ctx := context.Background()
	t.Run("query auth puts key last, after the method's and WithQuery's parameters", func(t *testing.T) {
		srv := newScripted(t, ok(`{}`))
		c, _ := newTestClient(t, srv.URL, WithQueryAuth())
		params := &EventsGetParams{OddsFormat: "decimal", MarketIDs: []int64{1, 2}}
		if _, _, err := c.Events.Get(ctx, "evt-1", params, WithQuery("zeta", "1"), WithQuery("alpha", "2")); err != nil {
			t.Fatal(err)
		}
		req := srv.only(t)
		want := [][2]string{{"odds_format", "decimal"}, {"market_ids", "1,2"}, {"zeta", "1"}, {"alpha", "2"}, {"key", testKey}}
		if !slices.Equal(req.Query, want) {
			t.Errorf("query = %v, want %v", req.Query, want)
		}
		if got := req.Header.Values(keyHeaderCanonical); len(got) != 0 {
			t.Errorf("key header = %q, want none", got)
		}
	})
	t.Run("a key with special characters round-trips in the query", func(t *testing.T) {
		srv := newScripted(t, ok(`{}`))
		c, _ := newTestClient(t, srv.URL, WithQueryAuth(), WithAPIKey("k+e/y=1&x"))
		if _, _, err := c.Events.Get(ctx, "evt-1", nil); err != nil {
			t.Fatal(err)
		}
		req := srv.only(t)
		if got := req.values("key"); len(got) != 1 || got[0] != "k+e/y=1&x" {
			t.Errorf("key = %q", got)
		}
	})
	t.Run("query auth can be set for one call", func(t *testing.T) {
		srv := newScripted(t, ok(`{}`))
		c, _ := newTestClient(t, srv.URL)
		if _, _, err := c.Events.Get(ctx, "evt-1", nil, WithQueryAuth()); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Events.Get(ctx, "evt-1", nil); err != nil {
			t.Fatal(err)
		}
		first, second := srv.requests()[0], srv.requests()[1]
		if len(first.values("key")) != 1 || len(first.Header.Values(keyHeaderCanonical)) != 0 {
			t.Errorf("first call: query %q header %v", first.RawQuery, first.Header)
		}
		if len(second.values("key")) != 0 || second.Header.Get(keyHeaderCanonical) != testKey {
			t.Errorf("second call: query %q header %v", second.RawQuery, second.Header)
		}
	})
}

func TestBaseURL(t *testing.T) {
	ctx := context.Background()
	t.Run("accepted forms", func(t *testing.T) {
		srv := newScripted(t)
		cases := []struct {
			name, baseURL, wantPath string
		}{
			{"plain origin", srv.URL, "/api/v2/sports"},
			{"a trailing slash is trimmed", srv.URL + "/", "/api/v2/sports"},
			{"a path prefix is kept", srv.URL + "/a/b", "/a/b/api/v2/sports"},
			{"several trailing slashes", srv.URL + "/proxy///", "/proxy/api/v2/sports"},
			{"an escaped prefix stays escaped", srv.URL + "/a%2Fb/", "/a%2Fb/api/v2/sports"},
			{"surrounding whitespace is trimmed", "  " + srv.URL + "/proxy \n", "/proxy/api/v2/sports"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				before := srv.count()
				c, _ := newTestClient(t, tc.baseURL)
				if _, _, err := c.Sports.List(ctx); err != nil {
					t.Fatal(err)
				}
				got := srv.requests()[before]
				if got.Path != tc.wantPath {
					t.Errorf("path = %q, want %q", got.Path, tc.wantPath)
				}
			})
		}
	})
	t.Run("rejected forms", func(t *testing.T) {
		bad := map[string]string{
			"empty":                  "",
			"no host":                "http://",
			"no scheme":              "127.0.0.1:8080",
			"a bare word":            "example",
			"ftp scheme":             "ftp://127.0.0.1",
			"websocket scheme":       "ws://127.0.0.1",
			"credentials":            "http://user:pass@127.0.0.1",
			"a user name only":       "http://user@127.0.0.1",
			"a query":                "http://127.0.0.1/?a=1",
			"a fragment":             "http://127.0.0.1/#top",
			"unparseable":            "://nope",
			"a control char in host": "http://127.0.0.1\x00/",
		}
		for name, value := range bad {
			t.Run(name, func(t *testing.T) {
				httpClient, counter := countingClient()
				c := NewClient(WithAPIKey(testKey), WithHTTPClient(httpClient), WithBaseURL(value))
				_, _, err := c.Sports.List(ctx)
				if !errors.Is(err, ErrInvalidArgument) {
					t.Fatalf("err = %v, want ErrInvalidArgument", err)
				}
				if counter.n.Load() != 0 {
					t.Error("a request was sent")
				}
			})
		}
	})
}

func TestInvalidOptionsFailTheCallAndSendNothing(t *testing.T) {
	ctx := context.Background()
	options := map[string]Option{
		"WithBaseURL without a host":     WithBaseURL("http://"),
		"WithTimeout(0)":                 WithTimeout(0),
		"WithTimeout(negative)":          WithTimeout(-time.Second),
		"WithMaxRetries(-1)":             WithMaxRetries(-1),
		"WithMaxRetries(11)":             WithMaxRetries(11),
		"WithRetry negative initial":     WithRetry(RetryConfig{InitialDelay: -1}),
		"WithRetry negative max delay":   WithRetry(RetryConfig{MaxDelay: -time.Second}),
		"WithRetry negative retry-after": WithRetry(RetryConfig{MaxRetryAfter: -time.Second}),
		"WithHeader empty name":          WithHeader("", "v"),
		"WithHeader blank name":          WithHeader("   ", "v"),
		"WithHeader CR in value":         WithHeader("X-A", "a\rb"),
		"WithHeader LF in value":         WithHeader("X-A", "a\nb"),
		"WithHeader LF in name":          WithHeader("X-A\nX-B", "v"),
		"WithQuery empty name":           WithQuery("", "v"),
		"WithHTTPClient(nil)":            WithHTTPClient(nil),
	}
	for name, opt := range options {
		t.Run(name+" as a client option", func(t *testing.T) {
			httpClient, counter := countingClient()
			c := NewClient(WithAPIKey(testKey), WithBaseURL("http://127.0.0.1:1"), WithHTTPClient(httpClient), opt)
			for i := 0; i < 2; i++ {
				_, resp, err := c.Sports.List(ctx)
				if !errors.Is(err, ErrInvalidArgument) {
					t.Fatalf("call %d: err = %v, want ErrInvalidArgument", i+1, err)
				}
				if resp != nil {
					t.Errorf("call %d: resp = %+v, want nil", i+1, resp)
				}
			}
			if counter.n.Load() != 0 {
				t.Error("a request was sent")
			}
		})
		t.Run(name+" as a call option leaves the client usable", func(t *testing.T) {
			srv := newScripted(t)
			c, _ := newTestClient(t, srv.URL)
			if _, _, err := c.Sports.List(ctx, opt); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("err = %v, want ErrInvalidArgument", err)
			}
			if srv.count() != 0 {
				t.Fatal("a request was sent")
			}
			if _, _, err := c.Sports.List(ctx); err != nil {
				t.Fatalf("the next call failed: %v", err)
			}
			if srv.count() != 1 {
				t.Errorf("server saw %d requests, want 1", srv.count())
			}
		})
	}
	t.Run("the first invalid option decides the error, and no option panics", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL)
		_, _, err := c.Sports.List(ctx, WithTimeout(-1), WithMaxRetries(99))
		if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "timeout") {
			t.Errorf("err = %v, want the timeout error first", err)
		}
	})
	t.Run("boundary values are accepted", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL, WithMaxRetries(10), WithTimeout(time.Second), WithRetry(RetryConfig{}))
		if _, _, err := c.Sports.List(ctx, WithMaxRetries(0)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a nil option is ignored", func(t *testing.T) {
		srv := newScripted(t)
		c := NewClient(nil, WithAPIKey(testKey), WithBaseURL(srv.URL), nil)
		if _, _, err := c.Sports.List(ctx, nil); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPerCallOptionsApplyToThatCallOnly(t *testing.T) {
	ctx := context.Background()
	t.Run("WithHeader on top of a client header keeps the client's", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL, WithHeader("X-Client", "c"))
		if _, _, err := c.Sports.List(ctx, WithHeader("X-Call", "k"), WithHeader("X-Client", "override")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		reqs := srv.requests()
		if reqs[0].Header.Get("X-Call") != "k" || reqs[0].Header.Get("X-Client") != "override" {
			t.Errorf("first call headers = %v", reqs[0].Header)
		}
		if reqs[1].Header.Get("X-Call") != "" || reqs[1].Header.Get("X-Client") != "c" {
			t.Errorf("second call headers = %v", reqs[1].Header)
		}
	})
	t.Run("WithQuery", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL, WithQuery("fromclient", "1"))
		if _, _, err := c.Sports.List(ctx, WithQuery("first", "a")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Sports.List(ctx, WithQuery("second", "b")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		reqs := srv.requests()
		want := [][][2]string{
			{{"fromclient", "1"}, {"first", "a"}},
			{{"fromclient", "1"}, {"second", "b"}},
			{{"fromclient", "1"}},
		}
		for i := range want {
			if !slices.Equal(reqs[i].Query, want[i]) {
				t.Errorf("call %d query = %v, want %v", i+1, reqs[i].Query, want[i])
			}
		}
	})
	t.Run("WithMaxRetries and WithRetry", func(t *testing.T) {
		srv := newScripted(t, failure(503, `{}`))
		c, sl := newTestClient(t, srv.URL, WithMaxRetries(1))
		c.Sports.List(ctx, WithMaxRetries(2), WithRetry(RetryConfig{InitialDelay: 100 * time.Millisecond}))
		c.Sports.List(ctx)
		if got := sl.waits(); !slices.Equal(got, durations(100, 200, 500)) {
			t.Errorf("waits = %v, want 100ms and 200ms, then 500ms for the second call", got)
		}
	})
	t.Run("WithBaseURL and WithHTTPClient", func(t *testing.T) {
		first, second := newScripted(t), newScripted(t)
		own, counter := countingClient()
		c, _ := newTestClient(t, first.URL)
		if _, _, err := c.Sports.List(ctx, WithBaseURL(second.URL), WithHTTPClient(own)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		if first.count() != 1 || second.count() != 1 || counter.n.Load() != 1 {
			t.Errorf("first server %d, second server %d, own client %d; want 1 each", first.count(), second.count(), counter.n.Load())
		}
	})
	t.Run("WithTimeout", func(t *testing.T) {
		srv := newScripted(t, nil, &reply{body: sportsBody, delay: 250 * time.Millisecond})
		c, _ := newTestClient(t, srv.URL, WithTimeout(10*time.Second), WithMaxRetries(0))
		_, _, err := c.Sports.List(ctx, WithTimeout(50*time.Millisecond))
		var conn *ConnectionError
		if !errors.As(err, &conn) || !conn.Timeout {
			t.Fatalf("first call err = %v, want a timeout", err)
		}
		// The second call is slower than 50 ms, so it would fail if the short timeout had stuck.
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatalf("second call: %v", err)
		}
	})
}

func TestRequestHeaders(t *testing.T) {
	ctx := context.Background()
	t.Run("Accept and User-Agent defaults", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL)
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		req := srv.only(t)
		if got := req.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q", got)
		}
		if got, want := req.Header.Get("User-Agent"), "therundown-go/"+Version; got != want {
			t.Errorf("User-Agent = %q, want %q", got, want)
		}
	})
	t.Run("WithHeader replaces User-Agent and Accept", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL, WithHeader("User-Agent", "my-app/2"), WithHeader("accept", "application/vnd.test"))
		if _, _, err := c.Sports.List(ctx); err != nil {
			t.Fatal(err)
		}
		req := srv.only(t)
		if got := req.Header.Values("User-Agent"); len(got) != 1 || got[0] != "my-app/2" {
			t.Errorf("User-Agent = %q", got)
		}
		if got := req.Header.Values("Accept"); len(got) != 1 || got[0] != "application/vnd.test" {
			t.Errorf("Accept = %q", got)
		}
	})
	t.Run("WithHeader cannot replace the key", func(t *testing.T) {
		for _, name := range []string{"X-TheRundown-Key", "x-therundown-key", "X-THERUNDOWN-KEY"} {
			t.Run(name, func(t *testing.T) {
				srv := newScripted(t)
				c, _ := newTestClient(t, srv.URL)
				if _, _, err := c.Sports.List(ctx, WithHeader(name, "other")); err != nil {
					t.Fatal(err)
				}
				got := srv.only(t).Header.Values(keyHeaderCanonical)
				if len(got) != 1 || got[0] != testKey {
					t.Errorf("key header values = %q, want exactly [%q]", got, testKey)
				}
			})
		}
	})
	t.Run("WithHeader cannot retype a JSON body", func(t *testing.T) {
		srv := newScripted(t, ok(`{}`))
		c, _ := newTestClient(t, srv.URL)
		if _, _, err := c.Odds.ParlayBook(ctx, &ParlayBookRequest{}, nil, WithHeader("Content-Type", "text/plain")); err != nil {
			t.Fatal(err)
		}
		if got := srv.only(t).Header.Values("Content-Type"); len(got) != 1 || got[0] != "application/json" {
			t.Errorf("Content-Type = %q", got)
		}
	})
}

// TestRedirectsAreNeverFollowed uses the default HTTP client and then the caller's own, which
// must be left as it was.
func TestRedirectsAreNeverFollowed(t *testing.T) {
	own, counter := countingClient()
	statuses := []int{301, 302, 303, 307, 308}
	for _, status := range statuses {
		for _, opts := range [][]Option{nil, {WithHTTPClient(own)}} {
			target := newScripted(t)
			origin := newScripted(t, failure(status, "", "Location", target.URL+"/landing"))
			c, _ := newTestClient(t, origin.URL, opts...)
			_, resp, err := c.Events.Get(context.Background(), "e1", nil)
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != status || !strings.Contains(apiErr.Message, "redirect") {
				t.Errorf("status %d: err = %v, want an *APIError that mentions a redirect", status, err)
			}
			if resp == nil || resp.Header.Get("Location") != target.URL+"/landing" {
				t.Errorf("status %d: resp = %+v, want the Location header", status, resp)
			}
			if origin.count() != 1 || target.count() != 0 {
				t.Errorf("status %d: origin saw %d requests and the target %d, want 1 and 0", status, origin.count(), target.count())
			}
		}
	}
	if own.CheckRedirect != nil {
		t.Error("the caller's client was modified: CheckRedirect is set")
	}
	if got := int(counter.n.Load()); got != len(statuses) {
		t.Errorf("the caller's transport carried %d requests, want %d", got, len(statuses))
	}
}

// serverWithHandler is a plain httptest server for tests that need a handler of their own.
func serverWithHandler(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}
