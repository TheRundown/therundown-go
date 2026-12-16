package therundown

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestWhereTheKeyComesFrom(t *testing.T) {
	server := newServer(t, answer(200, sportsBody))
	for _, tc := range []struct{ option, first, second, want string }{
		{"own", "one", "two", "own"},
		{" \tcafé\n", "", "", "café"},
		{"", " one\n", "two", "one"},
		{"", "  ", "two", "two"},
		{"", "", " ", ""},
	} {
		t.Setenv("THERUNDOWN_API_KEY", tc.first)
		t.Setenv("RUNDOWN_KEY", tc.second)
		opts := []Option{WithBaseURL(server.url)}
		if tc.option != "" {
			opts = append(opts, WithAPIKey(tc.option))
		}
		client := NewClient(opts...)
		if _, _, err := client.Sports.List(background); err != nil {
			t.Fatal(err)
		}
		seen := server.requests()
		if key := seen[len(seen)-1].Header.Values("X-TheRundown-Key"); !slices.Equal(key, strings.Fields(tc.want)) {
			t.Errorf("%+v: key header = %q", tc, key)
		}
		if client.HasAPIKey() != (tc.want != "") {
			t.Errorf("%+v: HasAPIKey = %v", tc, client.HasAPIKey())
		}
	}
}

func TestCallsWithoutAKey(t *testing.T) {
	clearKeyEnv(t)
	server := newServer(t, answer(200, "{}"))
	client := NewClient(WithBaseURL(server.url))
	var sent []string
	for _, tc := range contractCases {
		if _, _, err := tc.call(background, client); err != ErrMissingAPIKey {
			sent = append(sent, tc.id)
		}
	}
	want := []string{
		"v2GetSports", "v2GetAffiliates", "v2GetSportsbooks", "v2GetSeasonTypes",
		"v2GetPublicOdds", "v2GetPublicSchedule", "v2GetPublicScheduleEvent", "v2GetPublicTournament",
		"v1GetSports", "v1GetAffiliates", "v1GetSportsbooks",
	}
	if !slices.Equal(sent, want) {
		t.Errorf("calls that need no key: %q\n                    want %q", sent, want)
	}
	client.Do(background, "GET", "/x", nil, nil, WithQueryAuth())
	seen := server.requests()
	if len(seen) != len(sent)+1 {
		t.Errorf("%d requests, want %d", len(seen), len(sent)+1)
	}
	for _, r := range seen {
		if r.Header["X-Therundown-Key"] != nil || r.URL.Query().Has("key") {
			t.Errorf("%s was sent with a key", r.RequestURI)
		}
	}
	// A call can have a key of its own.
	if err := errOf(client.Events.Get(background, "e1", nil, WithAPIKey("own"))); err != nil {
		t.Error(err)
	}
	if err := errOf(client.Events.Get(background, "e1", nil)); err != ErrMissingAPIKey {
		t.Errorf("the next call: err = %v, want ErrMissingAPIKey", err)
	}
}

func TestSettingsThatAreNotValid(t *testing.T) {
	clearKeyEnv(t)
	server := newServer(t, answer(200, sportsBody))
	good := server.client()
	const characters, parts, delays = "contains characters that cannot be sent in an HTTP header", "the base URL must not hold credentials, a query or a fragment", "retry delays must not be negative"
	for _, tc := range []struct {
		option Option
		want   string
	}{
		{WithAPIKey(" \t "), "the API key must not be empty or blank"},
		{WithAPIKey("a\x1fb"), "the API key must not contain control characters"},
		{WithAPIKey("a\x7fb"), "the API key must not contain control characters"},
		{WithAPIKey("aĀb"), "the API key " + characters},
		{WithBaseURL(""), "the base URL must be a valid URL"},
		{WithBaseURL("https://"), "the base URL must be a valid URL"},
		{WithBaseURL("therundown.io"), "the base URL must be a valid URL"},
		{WithBaseURL("://therundown.io"), "the base URL must be a valid URL"},
		{WithBaseURL("ws://therundown.io"), "the base URL must start with https:// or http://"},
		{WithBaseURL("https://user@therundown.io"), parts},
		{WithBaseURL("https://therundown.io?a=1"), parts},
		{WithBaseURL("https://therundown.io#top"), parts},
		{WithHTTPClient(nil), "the HTTP client must not be nil"},
		{WithTimeout(0), "the timeout must be positive"},
		{WithMaxRetries(-1), "max retries must be from 0 to 10"},
		{WithMaxRetries(11), "max retries must be from 0 to 10"},
		{WithRetry(RetryConfig{InitialDelay: -1}), delays},
		{WithRetry(RetryConfig{MaxDelay: -1}), delays},
		{WithRetry(RetryConfig{MaxRetryAfter: -1}), delays},
		{WithHeader(" ", "v"), "a header name must not be empty"},
		{WithHeader("X-A", "a\rb"), "a header must not contain a line break"},
		{WithHeader("X-A\n", "v"), "a header must not contain a line break"},
		{WithQuery("", "v"), "a query parameter name must not be empty"},
	} {
		// Of two problems the first is reported.
		second := WithQuery("", "v")
		for _, err := range []error{
			errOf(server.client(tc.option, second).Sports.List(background)),
			errOf(good.Sports.List(background, tc.option, second)),
		} {
			if !errors.Is(err, ErrInvalidArgument) || err.Error() != "therundown: invalid argument: "+tc.want {
				t.Errorf("err = %v, want %s", err, tc.want)
			}
		}
	}
	for variable, key := range map[string]string{"THERUNDOWN_API_KEY": "aĀb", "RUNDOWN_KEY": "aĀb"} {
		clearKeyEnv(t)
		t.Setenv(variable, key)
		client := NewClient(WithBaseURL(server.url))
		err := errOf(client.Sports.List(background))
		if client.HasAPIKey() || !errors.Is(err, ErrInvalidArgument) || err.Error() != "therundown: invalid argument: the "+variable+" environment variable "+characters {
			t.Errorf("%s: err = %v", variable, err)
		}
	}
	if n := len(server.requests()); n != 0 {
		t.Errorf("%d requests were sent, want none", n)
	}
	// A call that was refused does no harm to the client. An option that is nil is left out.
	if err := errOf(good.Sports.List(background, nil, WithMaxRetries(10))); err != nil {
		t.Error(err)
	}
}

func TestCallOptionsAreForThatCallAlone(t *testing.T) {
	server := newServer(t, answer(503, ""))
	// The key header always carries the client's own key.
	client := server.client(WithMaxRetries(1), WithQuery("q", "client"), WithHeader("X-App", "client"), WithHeader("user-agent", "my-app/2"), WithHeader("x-therundown-key", "other"))
	client.Sports.List(background, WithMaxRetries(2), WithRetry(RetryConfig{InitialDelay: 100 * time.Millisecond}), WithQuery("q", "call"), WithHeader("x-app", "call"), WithHeader("Accept", "text/plain"), WithHeader("X-THERUNDOWN-KEY", "other"))
	client.Sports.List(background)
	if want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 500 * time.Millisecond}; !slices.Equal(server.waits, want) {
		t.Errorf("waits = %v, want %v", server.waits, want)
	}
	seen := server.requests()
	for i, want := range map[int]string{
		0: "/api/v2/sports?q=client&q=call [call] [my-app/2] [text/plain] [test-key-123]",
		4: "/api/v2/sports?q=client [client] [my-app/2] [application/json] [test-key-123]",
	} {
		h := seen[i].Header
		if got := fmt.Sprint(seen[i].RequestURI, " ", h["X-App"], h["User-Agent"], h["Accept"], h["X-Therundown-Key"]); got != want {
			t.Errorf("request %d = %s\nwant %s", i, got, want)
		}
	}
}

func TestTheKeyInTheURLIsTheLastParameter(t *testing.T) {
	server := newServer(t, answer(200, "{}"))
	client := server.client(WithAPIKey("k +e/y=1&x~"), WithQuery("client", "1"))
	_, _, err := client.Events.Get(background, "e1", &EventsGetParams{OddsFormat: "decimal"}, WithQueryAuth(), WithQuery("call", "2"))
	if err != nil {
		t.Fatal(err)
	}
	r := server.requests()[0]
	if want := "/api/v2/events/e1?odds_format=decimal&client=1&call=2&key=k+%2Be%2Fy%3D1%26x~"; r.RequestURI != want || r.Header["X-Therundown-Key"] != nil {
		t.Errorf("request = %s with the key header %q\n   want %s without one", r.RequestURI, r.Header["X-Therundown-Key"], want)
	}
}

func TestABaseURLKeepsItsPath(t *testing.T) {
	server := newServer(t, answer(200, sportsBody))
	client := server.client()
	for end, want := range map[string]string{
		"":            "/api/v2/sports",
		"/ \n":        "/api/v2/sports",
		"/proxy":      "/proxy/api/v2/sports",
		"/a%2Fb/c///": "/a%2Fb/c/api/v2/sports",
	} {
		if _, _, err := client.Sports.List(background, WithBaseURL(" "+server.url+end)); err != nil {
			t.Fatal(err)
		}
		seen := server.requests()
		if got := seen[len(seen)-1].RequestURI; got != want {
			t.Errorf("%q: request = %s, want %s", end, got, want)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRedirectsAreNeverFollowed(t *testing.T) {
	target := newServer(t, answer(200, sportsBody))
	own := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		r.Header.Set("X-Own", "yes")
		return http.DefaultTransport.RoundTrip(r)
	})}
	for _, status := range []int{301, 302, 303, 307, 308} {
		server := newServer(t, answer(status, "", "Location", target.url))
		client := server.client()
		for _, opts := range [][]Option{nil, {WithHTTPClient(own)}} {
			_, resp, err := client.Sports.List(background, opts...)
			var refusal *APIError
			if !errors.As(err, &refusal) || refusal.StatusCode != status || resp.Header.Get("Location") != target.url {
				t.Errorf("%d: err = %v, want an *APIError and the Location header", status, err)
			}
		}
		if seen := server.requests(); len(seen) != 2 || seen[0].Header.Get("X-Own") != "" || seen[1].Header.Get("X-Own") != "yes" {
			t.Errorf("%d: the server saw %d requests, want one from each HTTP client", status, len(seen))
		}
	}
	if n := len(target.requests()); n != 0 {
		t.Errorf("%d redirects were followed", n)
	}
	if own.CheckRedirect != nil {
		t.Error("the caller's HTTP client was changed")
	}
}

func TestDo(t *testing.T) {
	server := newServer(t, answer(503, ""), answer(200, sportsBody), answer(204, ""))
	client := server.client()
	var out SportsResponse
	resp, err := client.Do(background, " get ", "/api/v2/sports", nil, &out, WithQuery("q", "a b&c"))
	if err != nil || resp.Retries != 1 || string(resp.Body) != sportsBody || out.GetSports()[0].GetSportID() != 4 {
		t.Errorf("GET = %+v, %v, decoded %+v", resp, err, out)
	}
	resp, err = client.Do(background, "PUT", "/x", map[string]any{"a": []any{1, "b"}}, nil, WithHeader("Content-Type", "text/plain"))
	if err != nil || resp.StatusCode != 204 {
		t.Errorf("PUT = %+v, %v", resp, err)
	}
	seen := server.requests()
	for i, want := range map[int]string{
		1: "GET /api/v2/sports?q=a+b%26c [test-key-123] [therundown-go/" + Version + "] [application/json] [] ",
		2: `PUT /x [test-key-123] [therundown-go/` + Version + `] [application/json] [application/json] {"a":[1,"b"]}`,
	} {
		r, h := seen[i], seen[i].Header
		if got := fmt.Sprint(r.Method, " ", r.RequestURI, " ", h["X-Therundown-Key"], h["User-Agent"], h["Accept"], h["Content-Type"], " ", r.body); got != want {
			t.Errorf("request = %s\n   want %s", got, want)
		}
	}
}

func TestDoThatCannotBeSent(t *testing.T) {
	const path = "the path must start with a slash and hold no query string (pass query parameters with WithQuery)"
	for _, tc := range []struct {
		method, path string
		body         any
		want         string
	}{
		{" ", "/x", nil, "the HTTP method must not be empty"},
		{"A B", "/x", nil, `the request cannot be built: net/http: invalid method "A B"`},
		{"GET", "", nil, path},
		{"GET", "x", nil, path},
		{"GET", "https://therundown.io/x", nil, path},
		{"GET", "/x?a=1", nil, path},
		{"GET", "/x#top", nil, path},
		{"POST", "/x", func() {}, "the request body cannot be encoded: json: unsupported type: func()"},
	} {
		resp, err := NewClient(WithAPIKey(testKey)).Do(background, tc.method, tc.path, tc.body, nil)
		if resp != nil || !errors.Is(err, ErrInvalidArgument) || err.Error() != "therundown: invalid argument: "+tc.want {
			t.Errorf("%q %q: %v, %v, want %s", tc.method, tc.path, resp, err, tc.want)
		}
	}
}

func TestOneClientServesManyGoroutines(t *testing.T) {
	// The first attempt of every call fails. The answer to the second repeats the id of its
	// request, so a mix-up between calls shows.
	var failed sync.Map
	server := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if _, again := failed.LoadOrStore(id, true); !again || r.Header.Get("X-Id") != id {
			w.WriteHeader(503)
			return
		}
		fmt.Fprintf(w, `{"sports":[{"sport_id":%s}]}`, id)
	})
	// After three parameters the client's list has room for a fourth. A call must not put its
	// own there.
	client := NewClient(WithAPIKey(testKey), WithBaseURL(server.url), WithMaxRetries(1), WithRetry(RetryConfig{InitialDelay: time.Millisecond}), WithQuery("a", ""), WithQuery("b", ""), WithQuery("c", ""))
	var calls sync.WaitGroup
	for id := range 50 {
		calls.Add(1)
		go func() {
			defer calls.Done()
			text := strconv.Itoa(id)
			out, _, err := client.Sports.List(background, WithQuery("id", text), WithHeader("X-Id", text))
			if err != nil || out.GetSports()[0].GetSportID() != int64(id) {
				t.Errorf("call %d = %+v, %v", id, out, err)
			}
		}()
	}
	calls.Wait()
}
