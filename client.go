package therundown

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	defaultBaseURL    = "https://therundown.io"
	defaultTimeout    = 30 * time.Second
	defaultMaxRetries = 2
	maxRetriesLimit   = 10
	userAgent         = "therundown-go/" + Version
)

// The environment variables read for the API key, in order.
var keyEnvNames = []string{"THERUNDOWN_API_KEY", "RUNDOWN_KEY"}

// A RetryConfig tunes the wait between retries. A zero field keeps its default.
type RetryConfig struct {
	// InitialDelay is the first wait. Each later wait doubles. Default: 500 ms.
	InitialDelay time.Duration
	// MaxDelay is the longest computed wait. Default: 8 s.
	MaxDelay time.Duration
	// MaxRetryAfter is the longest Retry-After the client will wait for. A longer one, such as a
	// daily data point limit, is returned at once instead of waited out. Default: 60 s.
	MaxRetryAfter time.Duration
}

var defaultRetry = RetryConfig{
	InitialDelay:  500 * time.Millisecond,
	MaxDelay:      8 * time.Second,
	MaxRetryAfter: 60 * time.Second,
}

// config is everything an Option can set. A call works on its own copy.
type config struct {
	apiKey     string
	keySet     bool
	queryAuth  bool
	baseURL    string
	httpClient *http.Client
	timeout    time.Duration
	maxRetries int
	retry      RetryConfig
	header     http.Header
	extraQuery [][2]string
	optionError
}

func (c *config) apply(opts []Option) {
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
}

// An optionError holds what is wrong with the first invalid option.
type optionError struct{ err error }

// check records a problem unless ok is true, and returns ok.
func (e *optionError) check(ok bool, format string, args ...any) bool {
	if !ok && e.err == nil {
		e.err = fmt.Errorf("%w: "+format, append([]any{ErrInvalidArgument}, args...)...)
	}
	return ok
}

// An Option configures a Client. Pass options to NewClient to set them for every call, or to
// one method to set them for that call alone:
//
//	client := therundown.NewClient(therundown.WithMaxRetries(4))
//	sports, _, err := client.Sports.List(ctx, therundown.WithTimeout(5*time.Second))
//
// An invalid option does not panic. The call that uses it returns an error that matches
// ErrInvalidArgument.
type Option func(*config)

// WithAPIKey sets the API key. Without it, the key comes from the THERUNDOWN_API_KEY
// environment variable. Calls that need no key work without one.
func WithAPIKey(key string) Option {
	return func(c *config) {
		checked, problem := checkAPIKey(key)
		if c.check(problem == "", "the API key %s", problem) {
			c.apiKey, c.keySet = checked, true
		}
	}
}

// WithQueryAuth sends the key as the key query parameter. The default is the X-TheRundown-Key
// request header, which keeps the key out of URLs and logs.
func WithQueryAuth() Option {
	return func(c *config) { c.queryAuth = true }
}

// WithBaseURL sets the API origin. The default is https://therundown.io.
func WithBaseURL(baseURL string) Option {
	return func(c *config) {
		u, err := url.Parse(strings.TrimSpace(baseURL))
		if !c.check(err == nil && u.Host != "", "the base URL must be a valid URL") {
			return
		}
		c.check(u.Scheme == "https" || u.Scheme == "http", "the base URL must start with https:// or http://")
		c.check(u.User == nil && u.RawQuery == "" && u.Fragment == "", "the base URL must not hold credentials, a query or a fragment")
		c.baseURL = u.Scheme + "://" + u.Host + strings.TrimRight(u.EscapedPath(), "/")
	}
}

// WithHTTPClient sets the HTTP client, for a proxy, custom TLS settings or a test server. The
// client's transport, cookie jar and timeout are used. Redirects are never followed, so a key
// is never sent on to another host.
func WithHTTPClient(client *http.Client) Option {
	return func(c *config) {
		if c.check(client != nil, "the HTTP client must not be nil") {
			clone := *client
			clone.CheckRedirect = noRedirect
			c.httpClient = &clone
		}
	}
}

// WithTimeout sets the time allowed for each attempt. The default is 30 seconds. To bound a
// whole call, retries included, pass a context with a deadline.
func WithTimeout(timeout time.Duration) Option {
	return func(c *config) {
		c.check(timeout > 0, "the timeout must be positive")
		c.timeout = timeout
	}
}

// WithMaxRetries sets how many times a failed call is tried again. The default is 2. Rate
// limits (429 with a short Retry-After), server errors (500, 502, 503, 504), timeouts and
// connection errors are retried. 0 turns retries off.
func WithMaxRetries(n int) Option {
	return func(c *config) {
		c.check(n >= 0 && n <= maxRetriesLimit, "max retries must be from 0 to %d", maxRetriesLimit)
		c.maxRetries = n
	}
}

// WithRetry tunes the wait between retries. A zero field keeps its current value.
func WithRetry(retry RetryConfig) Option {
	return func(c *config) {
		c.check(min(retry.InitialDelay, retry.MaxDelay, retry.MaxRetryAfter) >= 0, "retry delays must not be negative")
		c.retry.InitialDelay = cmp.Or(retry.InitialDelay, c.retry.InitialDelay)
		c.retry.MaxDelay = cmp.Or(retry.MaxDelay, c.retry.MaxDelay)
		c.retry.MaxRetryAfter = cmp.Or(retry.MaxRetryAfter, c.retry.MaxRetryAfter)
	}
}

// WithHeader adds a request header. It replaces an earlier header of the same name.
func WithHeader(name, value string) Option {
	return func(c *config) {
		c.check(strings.TrimSpace(name) != "", "a header name must not be empty")
		c.check(!strings.ContainsAny(name+value, "\r\n"), "a header must not contain a line break")
		// A call works on a copy of the client's settings, so the header map is copied before
		// it changes.
		c.header = c.header.Clone()
		c.header.Set(name, value)
	}
}

// WithQuery adds a query parameter to the request, after the ones the method sends. Use it for
// a parameter this version of the package does not know yet.
func WithQuery(name, value string) Option {
	return func(c *config) {
		c.check(name != "", "a query parameter name must not be empty")
		c.extraQuery = append(c.extraQuery[:len(c.extraQuery):len(c.extraQuery)], [2]string{name, value})
	}
}

// checkAPIKey returns the key with surrounding space removed, or what is wrong with it.
func checkAPIKey(key string) (string, string) {
	key = strings.TrimSpace(key)
	if key == "" {
		return "", "must not be empty or blank"
	}
	for _, r := range key {
		if r < 0x20 || r == 0x7f {
			return "", "must not contain control characters"
		}
		if r > 0xff {
			return "", "contains characters that cannot be sent in an HTTP header"
		}
	}
	return key, ""
}

// noRedirect stops a client at a redirect, which would carry the key header to another host.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

var defaultHTTPClient = &http.Client{CheckRedirect: noRedirect}

// NewClient returns a client for TheRundown API.
//
// With no options it reads the API key from the THERUNDOWN_API_KEY environment variable and
// calls https://therundown.io with a 30 second timeout and up to 2 retries.
//
//	client := therundown.NewClient()
//	sports, _, err := client.Sports.List(ctx)
func NewClient(opts ...Option) *Client {
	cfg := config{
		baseURL:    defaultBaseURL,
		httpClient: defaultHTTPClient,
		timeout:    defaultTimeout,
		maxRetries: defaultMaxRetries,
		retry:      defaultRetry,
		header:     http.Header{},
	}
	cfg.apply(opts)
	if !cfg.keySet {
		for _, name := range keyEnvNames {
			value := os.Getenv(name)
			if strings.TrimSpace(value) == "" {
				continue
			}
			checked, problem := checkAPIKey(value)
			if cfg.check(problem == "", "the %s environment variable %s", name, problem) {
				cfg.apiKey = checked
			}
			break
		}
	}
	c := &Client{t: &transport{cfg: cfg, sleep: sleep, random: rand.Float64}}
	c.initServices()
	return c
}

// HasAPIKey reports whether the client has an API key. The key itself is never exposed.
func (c *Client) HasAPIKey() bool { return c.t.cfg.apiKey != "" }

// Do sends a request to an API path this package has no method for yet. It applies the same
// authentication, retries, errors and response metadata as every other call.
//
// The path starts with a slash, for example "/api/v2/sports". Query parameters go in WithQuery
// options. A body that is not nil is sent as JSON. When out is not nil, the JSON response is
// decoded into it. The undecoded response is in Response.Body either way.
//
// Do sends the API key when the client has one and does not fail when it has none, so it also
// reaches the endpoints that need no key.
func (c *Client) Do(ctx context.Context, method, path string, body, out any, opts ...Option) (*Response, error) {
	method = strings.ToUpper(strings.TrimSpace(method))
	if method == "" {
		return nil, fmt.Errorf("%w: the HTTP method must not be empty", ErrInvalidArgument)
	}
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "?#") {
		return nil, fmt.Errorf("%w: the path must start with a slash and hold no query string (pass query parameters with WithQuery)", ErrInvalidArgument)
	}
	return c.call(ctx, &operation{method: method, path: path, body: body, keyless: true}, out, opts)
}

// service is the base of every endpoint group.
type service struct {
	client *Client
}
