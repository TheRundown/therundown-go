package therundown

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// The key must not reach an error, a header of an answer or the body of an error answer. These
// answers repeat the key and the URL in the places a proxy might.
func TestTheKeyNeverLeaks(t *testing.T) {
	repeat := func(status int, format string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Debug-Url", r.RequestURI)
			w.WriteHeader(status)
			fmt.Fprintf(w, format, r.URL.Query().Get("key")+r.Header.Get("X-TheRundown-Key"), r.RequestURI)
		}
	}
	proxy := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("proxy refused %s", r.URL)
	})}
	const target = "/api/v2/events/e1?key=[redacted]"
	// A key that is escaped in a URL, and one that is not.
	for _, key := range []string{testKey, "sp+ec/ial=key&x"} {
		for _, tc := range []struct {
			name   string
			answer http.HandlerFunc
			opts   []Option
			want   string
		}{
			{"a refusal", repeat(401, `{"message":"%s is bad in %s today"}`), nil, "therundown: HTTP 401 from GET /api/v2/events/e1: [redacted] is bad in " + target + " today"},
			{"an error page", repeat(502, "<html>%s %s</html>"), nil, "therundown: HTTP 502 from GET /api/v2/events/e1: Bad Gateway"},
			{"an answer that is not JSON", repeat(200, "%s %s"), nil, "therundown: the API answered with a body that is not JSON"},
			{"a proxy that fails", silence, []Option{WithHTTPClient(proxy)}, "therundown: could not reach the API: proxy refused http://localhost" + target},
			{"no connection", silence, []Option{WithBaseURL(deadURL)}, "connection refused"},
			{"an answer that can be read", repeat(200, `{"events":[{"event_id":"%s %s"}]}`), nil, ""},
		} {
			server := newServer(t, tc.answer)
			opts := append([]Option{WithAPIKey(key), WithQueryAuth(), WithMaxRetries(0)}, tc.opts...)
			_, resp, err := server.client(opts...).Events.Get(background, "e1", nil)
			var texts []string
			for e := err; e != nil; e = errors.Unwrap(e) {
				texts = append(texts, fmt.Sprintf("%v %+v %#v", e, e, e))
			}
			if resp != nil {
				// The rest of a header stays. The body of a 2xx answer is the caller's data.
				if got := resp.Header.Get("X-Debug-Url"); got != target {
					t.Errorf("%s: X-Debug-Url = %s, want %s", tc.name, got, target)
				}
				if resp.StatusCode != 200 {
					texts = append(texts, string(resp.Body))
				} else if !strings.Contains(string(resp.Body), key) {
					t.Errorf("%s: body = %s, want it as sent", tc.name, resp.Body)
				}
			}
			for _, text := range texts {
				if strings.Contains(text, key) || strings.Contains(text, url.QueryEscape(key)) {
					t.Errorf("%s: the key is in %s", tc.name, text)
				}
			}
			if tc.want == "" {
				if err != nil {
					t.Errorf("%s: %v", tc.name, err)
				}
			} else if err == nil || !strings.Contains(strings.Replace(err.Error(), server.url, "http://localhost", 1), tc.want) {
				t.Errorf("%s: err = %v\n  want %s", tc.name, err, tc.want)
			}
		}

		// The key can also come back from its header.
		server := newServer(t, repeat(403, `{"message":"%s is bad in %s"}`))
		_, resp, err := server.client(WithAPIKey(key)).Events.Get(background, "e1", nil)
		if want := "[redacted] is bad in /api/v2/events/e1"; err == nil || !strings.HasSuffix(err.Error(), want) || string(resp.Body) != `{"message":"`+want+`"}` {
			t.Errorf("the key in its header: err = %v, body = %s", err, resp.Body)
		}
	}
}

func TestRedact(t *testing.T) {
	const key = "sp+ec/ial=key"
	for text, want := range map[string]string{
		"GET https://h/p?a=1&key=other&b=2 and ?KEY=other": "GET https://h/p?a=1&key=[redacted]&b=2 and ?KEY=[redacted]",
		`"https://h/p?key=other"`:                          `"https://h/p?key=[redacted]"`,
		key + " twice: " + key:                             "[redacted] twice: [redacted]",
		"escaped: sp%2Bec%2Fial%3Dkey":                     "escaped: [redacted]",
		"monkey=1 key=1":                                   "monkey=1 key=1",
	} {
		if got := redact(text, key); got != want {
			t.Errorf("redact(%s) = %s, want %s", text, got, want)
		}
	}
	if got := redact("?key=abc and abc", ""); got != "?key=[redacted] and abc" {
		t.Errorf("without a key: %s", got)
	}
}
