package therundown

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// The key must never reach an error message, the error chain, a Response header or a Response
// body (for an error status). The tests use query auth, the mode that puts the key in the URL,
// and servers that echo the URL back in every place a proxy might.

// leakKeys are run through every scenario: a plain key, and one whose URL-escaped form differs.
var leakKeys = map[string]string{
	"plain key":            testKey,
	"key needing escaping": "sp+ec/ial=key&x",
}

// keyForms returns the key as it can appear in text: raw and URL-escaped.
func keyForms(key string) []string {
	forms := []string{key}
	if escaped := url.QueryEscape(key); escaped != key {
		forms = append(forms, escaped)
	}
	return forms
}

// assertErrorTextClean checks every way an error can print, and every error in its chain.
func assertErrorTextClean(t *testing.T, key string, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("want an error")
	}
	var texts []string
	texts = append(texts, err.Error(), fmt.Sprintf("%v", err), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err), fmt.Sprintf("%s", err))
	for e := err; e != nil; e = errors.Unwrap(e) {
		texts = append(texts, e.Error(), fmt.Sprintf("%v", e), fmt.Sprintf("%+v", e))
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		texts = append(texts, apiErr.Message, apiErr.Path, apiErr.Code, apiErr.RequestID, apiErr.UpgradeURL)
	}
	for _, form := range keyForms(key) {
		if text, found := containsAny(form, texts...); found {
			t.Errorf("the key %q appears in error text %q", form, text)
		}
	}
}

// assertResponseClean checks the Response of an error reply: every header value and the body.
func assertResponseClean(t *testing.T, key string, resp *Response, checkBody bool) {
	t.Helper()
	if resp == nil {
		t.Fatal("want a Response")
	}
	for name, values := range resp.Header {
		for _, v := range values {
			for _, form := range keyForms(key) {
				if strings.Contains(v, form) {
					t.Errorf("header %s = %q holds the key", name, v)
				}
			}
		}
	}
	if checkBody {
		for _, form := range keyForms(key) {
			if strings.Contains(string(resp.Body), form) {
				t.Errorf("Response.Body = %q holds the key", resp.Body)
			}
		}
	}
}

func TestKeyNeverLeaks(t *testing.T) {
	ctx := context.Background()
	for keyName, key := range leakKeys {
		t.Run(keyName, func(t *testing.T) {
			t.Run("a refused connection", func(t *testing.T) {
				c, _ := newTestClient(t, deadURL(t), WithQueryAuth(), WithAPIKey(key), WithMaxRetries(0))
				_, resp, err := c.Events.Get(ctx, "evt-1", nil)
				var conn *ConnectionError
				if !errors.As(err, &conn) {
					t.Fatalf("err = %v, want a *ConnectionError", err)
				}
				if resp != nil {
					t.Errorf("resp = %+v, want nil", resp)
				}
				assertErrorTextClean(t, key, err)
			})
			t.Run("a refused connection that is retried", func(t *testing.T) {
				c, _ := newTestClient(t, deadURL(t), WithQueryAuth(), WithAPIKey(key), WithMaxRetries(2))
				_, _, err := c.Events.Get(ctx, "evt-1", nil)
				assertErrorTextClean(t, key, err)
			})
			t.Run("a 401 that echoes the request URL", func(t *testing.T) {
				srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
					full := "http://" + r.Host + r.URL.RequestURI()
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("X-Debug-Url", full)
					w.Header().Set("X-Debug-Key", "the key was "+r.URL.Query().Get("key"))
					w.WriteHeader(401)
					fmt.Fprintf(w, `{"message":"invalid key for %s","error":"the key %s is unknown"}`, full, r.URL.Query().Get("key"))
				})
				c, _ := newTestClient(t, srv.URL, WithQueryAuth(), WithAPIKey(key), WithMaxRetries(0))
				_, resp, err := c.Events.Get(ctx, "evt-1", nil)
				if !errors.Is(err, ErrAuthentication) {
					t.Fatalf("err = %v", err)
				}
				assertErrorTextClean(t, key, err)
				assertResponseClean(t, key, resp, true)
				var apiErr *APIError
				errors.As(err, &apiErr)
				if !strings.Contains(apiErr.Message, "invalid key for") || !strings.Contains(apiErr.Message, "[redacted]") {
					t.Errorf("Message = %q, want the text kept with the key replaced by [redacted]", apiErr.Message)
				}
				if !strings.Contains(resp.Header.Get("X-Debug-Url"), "/api/v2/events/evt-1") {
					t.Errorf("X-Debug-Url = %q, the rest of the header should survive", resp.Header.Get("X-Debug-Url"))
				}
			})
			t.Run("a 302 whose Location echoes the URL", func(t *testing.T) {
				srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Location", "https://elsewhere.example.com/login?next=http://"+r.Host+r.URL.RequestURI())
					w.WriteHeader(302)
				})
				c, _ := newTestClient(t, srv.URL, WithQueryAuth(), WithAPIKey(key), WithMaxRetries(0))
				_, resp, err := c.Events.Get(ctx, "evt-1", nil)
				var apiErr *APIError
				if !errors.As(err, &apiErr) || apiErr.StatusCode != 302 {
					t.Fatalf("err = %v", err)
				}
				assertErrorTextClean(t, key, err)
				assertResponseClean(t, key, resp, true)
				if !strings.HasPrefix(resp.Header.Get("Location"), "https://elsewhere.example.com/login") {
					t.Errorf("Location = %q, the rest of the header should survive", resp.Header.Get("Location"))
				}
			})
			t.Run("a 200 that is not JSON and echoes the URL", func(t *testing.T) {
				srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/html")
					w.Header().Set("X-Debug-Url", "http://"+r.Host+r.URL.RequestURI())
					fmt.Fprintf(w, "<html>you asked for http://%s%s</html>", r.Host, r.URL.RequestURI())
				})
				c, _ := newTestClient(t, srv.URL, WithQueryAuth(), WithAPIKey(key), WithMaxRetries(0))
				_, resp, err := c.Events.Get(ctx, "evt-1", nil)
				var unexpected *UnexpectedResponseError
				if !errors.As(err, &unexpected) {
					t.Fatalf("err = %v, want an *UnexpectedResponseError", err)
				}
				// Only the error text must be clean here. A 2xx body is the caller's data and is
				// returned as the server sent it, so Response.Body is not checked.
				assertErrorTextClean(t, key, err)
				assertResponseClean(t, key, resp, false)
				assertResponseClean(t, key, unexpected.Response, false)
				// The echo really reached the client: the raw 2xx body still holds the URL.
				if !strings.Contains(string(resp.Body), "/api/v2/events/evt-1") {
					t.Errorf("Response.Body = %q, want the raw body as sent", resp.Body)
				}
			})
			t.Run("a 200 JSON string where an object is expected", func(t *testing.T) {
				srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
					fmt.Fprintf(w, "%q", "http://"+r.Host+r.URL.RequestURI())
				})
				c, _ := newTestClient(t, srv.URL, WithQueryAuth(), WithAPIKey(key), WithMaxRetries(0))
				_, _, err := c.Events.Get(ctx, "evt-1", nil)
				assertErrorTextClean(t, key, err)
			})
			t.Run("a 500 that echoes the URL, after retries", func(t *testing.T) {
				srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(500)
					fmt.Fprintf(w, "failed: %s", r.URL.RequestURI())
				})
				c, _ := newTestClient(t, srv.URL, WithQueryAuth(), WithAPIKey(key), WithMaxRetries(2))
				_, resp, err := c.Events.Get(ctx, "evt-1", nil)
				assertErrorTextClean(t, key, err)
				assertResponseClean(t, key, resp, true)
			})
			t.Run("header auth: a key echoed in an error body is removed", func(t *testing.T) {
				srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(403)
					fmt.Fprintf(w, `{"message":"key %s is not allowed"}`, r.Header.Get("X-TheRundown-Key"))
				})
				c, _ := newTestClient(t, srv.URL, WithAPIKey(key), WithMaxRetries(0))
				_, resp, err := c.Events.Get(ctx, "evt-1", nil)
				assertErrorTextClean(t, key, err)
				assertResponseClean(t, key, resp, true)
			})
		})
	}
}

func TestKeyNeverLeaksWithCallerContext(t *testing.T) {
	// A cancelled or timed-out call returns the context's own error, which has no URL in it.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(srv.Close)
	c, _ := newTestClient(t, srv.URL, WithQueryAuth(), WithMaxRetries(0))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := c.Events.Get(ctx, "evt-1", nil)
	assertErrorTextClean(t, testKey, err)
}

func TestRedact(t *testing.T) {
	cases := []struct {
		name, text, key, want string
	}{
		{"a key= value in a URL", "GET https://h/api?key=abc123 failed", "other", "GET https://h/api?key=[redacted] failed"},
		{"a key= value in the middle of a query", "https://h/p?a=1&key=abc&b=2", "", "https://h/p?a=1&key=[redacted]&b=2"},
		{"a KEY= value in any case", "https://h/p?KEY=abc&x=1", "", "https://h/p?KEY=[redacted]&x=1"},
		{"a key= value in a quoted string", `"https://h/p?key=abc"`, "", `"https://h/p?key=[redacted]"`},
		{"two key= values", "?key=one and &key=two", "", "?key=[redacted] and &key=[redacted]"},
		{"the key anywhere in the text", "your key test-key-123 is bad", "test-key-123", "your key [redacted] is bad"},
		{"the key twice", "test-key-123 and test-key-123", "test-key-123", "[redacted] and [redacted]"},
		{"the URL-escaped form of a key", "sent sp%2Bec%2Fial%3Dkey", "sp+ec/ial=key", "sent [redacted]"},
		{"both the raw and escaped forms", "raw sp+ec/ial=key escaped sp%2Bec%2Fial%3Dkey", "sp+ec/ial=key", "raw [redacted] escaped [redacted]"},
		{"a key that is also in a key= value", "https://h?key=test-key-123", "test-key-123", "https://h?key=[redacted]"},
		{"text with no key is unchanged", "nothing to see; monkey=1", "test-key-123", "nothing to see; monkey=1"},
		{"an empty key redacts only the URL form", "key is test-key-123 ?key=abc", "", "key is test-key-123 ?key=[redacted]"},
		{"an empty text", "", "test-key-123", ""},
		{"key= without ? or & is not a URL parameter", "key=abc", "", "key=abc"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := redact(tc.text, tc.key); got != tc.want {
				t.Errorf("redact(%q, %q) = %q, want %q", tc.text, tc.key, got, tc.want)
			}
		})
	}
}
