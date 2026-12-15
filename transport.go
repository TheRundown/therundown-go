package therundown

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"
)

// An operation is one API call, ready to send.
type operation struct {
	method string
	// path is the route with the arguments filled in.
	path    string
	query   query
	body    any
	keyless bool
}

// transport sends operations: it builds the URL and headers, applies the timeout, retries,
// and decodes the result.
type transport struct {
	cfg config
	// sleep and random are fields so tests can replace them.
	sleep  func(ctx context.Context, d time.Duration) error
	random func() float64
}

// sleep waits for d, or until ctx is done.
func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// settings returns the client's settings with the options of one call applied.
func (t *transport) settings(opts []Option) (*config, error) {
	cfg := t.cfg
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.err != nil {
		return nil, cfg.err
	}
	return &cfg, nil
}

func (c *Client) call(ctx context.Context, op *operation, out any, opts []Option) (*Response, error) {
	t := c.t
	cfg, err := t.settings(opts)
	if err != nil {
		return nil, err
	}
	if !op.keyless && cfg.apiKey == "" {
		return nil, ErrMissingAPIKey
	}
	target := cfg.url(op.path, op.query)
	var body []byte
	if op.body != nil {
		if body, err = json.Marshal(op.body); err != nil {
			return nil, fmt.Errorf("%w: the request body cannot be encoded: %v", ErrInvalidArgument, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for attempt := 1; ; attempt++ {
		resp, err := t.attempt(ctx, cfg, op, target, body, attempt-1)
		if err == nil {
			return resp, decode(resp, out)
		}
		if attempt > cfg.maxRetries {
			return resp, err
		}
		delay, retry := retryDelay(err, attempt, cfg.retry, t.random())
		if !retry {
			return resp, err
		}
		if err := t.sleep(ctx, delay); err != nil {
			return nil, err
		}
	}
}

// attempt sends the request once. It returns the response for any HTTP answer, with an
// *APIError when the status is not 2xx.
func (t *transport) attempt(ctx context.Context, cfg *config, op *operation, target string, body []byte, retries int) (*Response, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(attemptCtx, op.method, target, reader)
	if err != nil {
		return nil, fmt.Errorf("%w: the request cannot be built: %s", ErrInvalidArgument, redact(err.Error(), cfg.apiKey))
	}
	// The client's own headers come last, so an option can never replace the key or the content
	// type.
	req.Header.Set("Accept", "application/json")
	cfg.setHeaders(req.Header)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	res, err := cfg.httpClient.Do(req)
	var data []byte
	if err == nil {
		data, err = io.ReadAll(res.Body)
		res.Body.Close()
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			// The caller cancelled, or the caller's own deadline passed.
			return nil, ctxErr
		}
		return nil, connectionError(cfg, err, attemptCtx.Err())
	}

	resp := &Response{StatusCode: res.StatusCode, Header: safeHeader(res.Header, cfg), Body: data, Retries: retries}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return resp, cfg.apiError(resp, op.method, op.path)
	}
	return resp, nil
}

// url returns the URL of a request or a stream, with the key in it when it is sent there.
func (c *config) url(path string, q query) string {
	all := query{pairs: append(append([][2]string(nil), q.pairs...), c.extraQuery...)}
	if c.apiKey != "" && c.queryAuth {
		all.add("key", c.apiKey)
	}
	if encoded := all.encode(); encoded != "" {
		path += "?" + encoded
	}
	return c.baseURL + path
}

// setHeaders sets the headers a request and a stream have in common.
func (c *config) setHeaders(h http.Header) {
	h.Set("User-Agent", userAgent)
	for name, values := range c.header {
		h[http.CanonicalHeaderKey(name)] = append([]string(nil), values...)
	}
	if c.apiKey != "" && !c.queryAuth {
		h.Del("X-TheRundown-Key")
		// The map is set directly to send the name as the API documents it.
		h["X-TheRundown-Key"] = []string{c.apiKey}
	}
}

// apiError builds the error for an answer that is not a success. An error page from a proxy can
// echo the request URL, so the key is removed.
func (c *config) apiError(resp *Response, method, path string) *APIError {
	resp.Body = []byte(redact(string(resp.Body), c.apiKey))
	err := errorFromResponse(resp, method, path)
	err.Message = redact(err.Message, c.apiKey)
	return err
}

// withoutURL returns the error inside a *url.Error, which prints the request URL and with it
// the key. Any other error is returned as it is.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		return urlErr.Err
	}
	return err
}

// decode reads a 2xx body into out.
func decode(resp *Response, out any) error {
	if out == nil {
		// Only Client.Do passes no target. Its caller reads Response.Body, which may be empty.
		return nil
	}
	if len(bytes.TrimSpace(resp.Body)) == 0 {
		return &UnexpectedResponseError{StatusCode: resp.StatusCode, Response: resp, message: "therundown: the API answered with an empty body"}
	}
	if err := json.Unmarshal(resp.Body, out); err != nil {
		message := "therundown: the API answered with a body this version of the package cannot read: " + err.Error()
		var syntax *json.SyntaxError
		if errors.As(err, &syntax) {
			message = "therundown: the API answered with a body that is not JSON"
		}
		return &UnexpectedResponseError{StatusCode: resp.StatusCode, Response: resp, message: message, cause: err}
	}
	return nil
}

// connectionError builds the error for an attempt that got no response.
func connectionError(cfg *config, err error, attemptErr error) *ConnectionError {
	cause := withoutURL(err)
	var netErr net.Error
	timedOut := errors.Is(attemptErr, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout())
	message := "therundown: could not reach the API: " + cause.Error()
	if timedOut {
		message = fmt.Sprintf("therundown: the request timed out after %s", cfg.timeout)
	}
	if text := cause.Error(); redact(text, cfg.apiKey) != text {
		cause = errors.New(redact(text, cfg.apiKey))
	}
	return &ConnectionError{Timeout: timedOut, message: redact(message, cfg.apiKey), cause: cause}
}

// safeHeader returns the response headers with the key removed. With the key in the URL, a
// header such as Location could repeat it.
func safeHeader(h http.Header, cfg *config) http.Header {
	if !cfg.queryAuth || cfg.apiKey == "" {
		return h
	}
	var clone http.Header
	for name, values := range h {
		for i, value := range values {
			if safe := redact(value, cfg.apiKey); safe != value {
				if clone == nil {
					clone = h.Clone()
				}
				clone[name][i] = safe
			}
		}
	}
	if clone != nil {
		return clone
	}
	return h
}

var retryableStatus = map[int]bool{408: true, 500: true, 502: true, 503: true, 504: true}

// retryDelay returns the wait before the next attempt, or false when the error must not be
// retried.
//
// Retried: connection errors and timeouts; 408, 500, 502, 503 and 504; and a 429 unless it
// reports a daily or monthly data point limit or asks for a wait longer than MaxRetryAfter. A
// Retry-After header sets the wait. Otherwise the wait doubles from InitialDelay up to
// MaxDelay, with jitter. attempt is the number of the attempt that just failed, from 1, and
// random is a value in [0, 1).
func retryDelay(err error, attempt int, policy RetryConfig, random float64) (time.Duration, bool) {
	var connErr *ConnectionError
	if errors.As(err, &connErr) {
		return backoff(attempt, policy, random), true
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		return 0, false
	}
	if apiErr.StatusCode == http.StatusTooManyRequests {
		if apiErr.LimitType == RateLimitDaily || apiErr.LimitType == RateLimitMonthly {
			return 0, false
		}
	} else if !retryableStatus[apiErr.StatusCode] {
		return 0, false
	}
	if wait, ok := apiErr.Response.RetryAfter(); ok {
		if wait > policy.MaxRetryAfter {
			return 0, false
		}
		// A little jitter so many clients told to wait one second do not all return together.
		return wait + time.Duration(random*250*float64(time.Millisecond)), true
	}
	return backoff(attempt, policy, random), true
}

func backoff(attempt int, policy RetryConfig, random float64) time.Duration {
	base := policy.MaxDelay
	if shift := attempt - 1; shift < 32 {
		if d := policy.InitialDelay << shift; d > 0 && d < base {
			base = d
		}
	}
	return time.Duration(float64(base) * (0.75 + random*0.5))
}
