package therundown

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const siteURL = "https://therundown.io"

// Errors to test for with errors.Is.
//
// The six HTTP errors match an *APIError by its status, so one check covers the common cases:
//
//	if errors.Is(err, therundown.ErrRateLimit) { ... }
//
// Use errors.As with *APIError to read the status, the message, the request id and the rest.
var (
	// ErrInvalidArgument reports an argument that failed validation. Nothing was sent.
	ErrInvalidArgument = errors.New("therundown: invalid argument")
	// ErrMissingAPIKey reports a call that needs an API key on a client that has none.
	// Nothing was sent.
	ErrMissingAPIKey = errors.New("therundown: this call needs an API key: use WithAPIKey or set THERUNDOWN_API_KEY (https://docs.therundown.io/authentication)")
	// ErrBadRequest matches HTTP 400: a parameter is invalid, or a V2 event id matches no event.
	ErrBadRequest = errors.New("therundown: bad request (HTTP 400)")
	// ErrAuthentication matches HTTP 401: the API key is missing or not valid.
	ErrAuthentication = errors.New("therundown: authentication failed (HTTP 401)")
	// ErrPermissionDenied matches HTTP 403: the key is valid but the plan, the history window
	// or an account limit does not cover the request.
	ErrPermissionDenied = errors.New("therundown: permission denied (HTTP 403)")
	// ErrNotFound matches HTTP 404: no such resource, or a misspelled path.
	ErrNotFound = errors.New("therundown: not found (HTTP 404)")
	// ErrRateLimit matches HTTP 429. APIError.LimitType says which limit was reached.
	ErrRateLimit = errors.New("therundown: rate limited (HTTP 429)")
	// ErrServer matches HTTP 500 to 599.
	ErrServer = errors.New("therundown: server error (HTTP 5xx)")
)

// A RateLimitType says which limit an HTTP 429 reports.
type RateLimitType string

// The values of RateLimitType.
const (
	// RateLimitRate is the per-second request limit. It clears in about a second.
	RateLimitRate RateLimitType = "rate"
	// RateLimitDaily is a daily data point limit. It clears when the day resets.
	RateLimitDaily RateLimitType = "daily"
	// RateLimitMonthly is a weekly or monthly data point limit. It clears when the window resets.
	RateLimitMonthly RateLimitType = "monthly"
	// RateLimitUnknown is a 429 that names no limit.
	RateLimitUnknown RateLimitType = "unknown"
)

// An APIError is an error status from the API.
//
// Test for a status with errors.Is and the Err values of this package, or read the fields
// after errors.As:
//
//	var apiErr *therundown.APIError
//	if errors.As(err, &apiErr) {
//		log.Printf("status %d, request id %s", apiErr.StatusCode, apiErr.RequestID)
//	}
type APIError struct {
	// StatusCode is the HTTP status code.
	StatusCode int
	// Code is the API's machine-readable error code, when the body has one.
	Code string
	// Message is the API's description of the error, or the standard text for the status.
	Message string
	// RequestID identifies the failed request, from X-Request-Id or else CF-Ray. Quote it to
	// support.
	RequestID string
	// Method is the request method.
	Method string
	// Path is the request path, without host or query string, so it never holds a key.
	Path string
	// Response has the status, the headers, the usage figures and the body of the error
	// response.
	Response *Response
	// UpgradeURL is where to upgrade the plan, when the API suggests it.
	UpgradeURL string

	// Feature is the capability the key lacks, when a 403 names it.
	Feature string
	// RequiredTier is the lowest plan that includes the request, when a 403 names it.
	RequiredTier string
	// EarliestAvailableDate is the earliest date the plan can read, for a history-window 403.
	EarliestAvailableDate string
	// HistoryDaysLimit is the plan's history window in days, for a history-window 403.
	HistoryDaysLimit int64

	// LimitType says which limit a 429 reports. It is empty for other statuses.
	LimitType RateLimitType
	// RetryAfter is how long to wait before trying again, from the Retry-After header. It is 0
	// when the response has no such header.
	RetryAfter time.Duration
	// Limit is the limit that was reached, when a 429 body reports it.
	Limit int64
	// Used is the amount used, when a 429 body reports it.
	Used int64
}

// Error returns "therundown: HTTP 403 from GET /api/v2/...: message (request id ...)".
func (e *APIError) Error() string {
	id := ""
	if e.RequestID != "" {
		id = " (request id " + e.RequestID + ")"
	}
	return fmt.Sprintf("therundown: HTTP %d from %s %s: %s%s", e.StatusCode, e.Method, e.Path, e.Message, id)
}

// Is reports whether target is the Err value for this error's status, so errors.Is(err,
// ErrNotFound) and the like work.
func (e *APIError) Is(target error) bool {
	switch target {
	case ErrBadRequest:
		return e.StatusCode == http.StatusBadRequest
	case ErrAuthentication:
		return e.StatusCode == http.StatusUnauthorized
	case ErrPermissionDenied:
		return e.StatusCode == http.StatusForbidden
	case ErrNotFound:
		return e.StatusCode == http.StatusNotFound
	case ErrRateLimit:
		return e.StatusCode == http.StatusTooManyRequests
	case ErrServer:
		return e.StatusCode >= 500 && e.StatusCode <= 599
	}
	return false
}

// A ConnectionError means no response arrived: DNS, TLS, a refused or dropped connection, or a
// timeout. Unwrap returns the underlying error.
type ConnectionError struct {
	// Timeout is true when the attempt did not finish within the timeout.
	Timeout bool

	message string
	cause   error
}

// Error returns the message, which never holds an API key.
func (e *ConnectionError) Error() string { return e.message }

// Unwrap returns the underlying error.
func (e *ConnectionError) Unwrap() error { return e.cause }

// An UnexpectedResponseError is a 2xx response whose body is not the JSON the call expects.
type UnexpectedResponseError struct {
	// StatusCode is the HTTP status code.
	StatusCode int
	// Response has the status, the headers and the body.
	Response *Response

	message string
	cause   error
}

// Error returns the message.
func (e *UnexpectedResponseError) Error() string { return e.message }

// Unwrap returns the decoding error, when there is one.
func (e *UnexpectedResponseError) Unwrap() error { return e.cause }

func bodyString(body map[string]any, name string) string {
	s, _ := body[name].(string)
	return s
}

func bodyInt(body map[string]any, name string) int64 {
	switch v := body[name].(type) {
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return n
		}
		if f, err := v.Float64(); err == nil {
			return int64(f)
		}
	case float64:
		return int64(v)
	}
	return 0
}

func classifyRateLimit(body map[string]any, resp *Response) RateLimitType {
	text := bodyString(body, "error")
	if text == "" {
		text = bodyString(body, "message")
	}
	text = strings.ToLower(text)
	period := strings.ToLower(bodyString(body, "period"))
	if strings.Contains(text, "daily") || period == "daily" {
		return RateLimitDaily
	}
	if strings.Contains(text, "monthly") || strings.Contains(text, "weekly") || period == "monthly" || period == "weekly" {
		return RateLimitMonthly
	}
	if strings.Contains(text, "rate limit") {
		return RateLimitRate
	}
	if wait, ok := resp.RetryAfter(); ok && wait <= 5*time.Second {
		return RateLimitRate
	}
	return RateLimitUnknown
}

// errorFromResponse builds the error for a response with an error status. The body must
// already have the key removed.
func errorFromResponse(resp *Response, method, path string) *APIError {
	var body map[string]any
	if len(resp.Body) > 0 {
		dec := json.NewDecoder(strings.NewReader(string(resp.Body)))
		dec.UseNumber()
		// Not JSON, or not an object: an HTML or text page from a proxy. The raw body stays on
		// the Response.
		_ = dec.Decode(&body)
	}
	status := resp.StatusCode
	message := bodyString(body, "message")
	if message == "" {
		message = bodyString(body, "error")
	}
	if message == "" {
		switch {
		case status >= 300 && status < 400:
			message = "the API answered with a redirect, which the client does not follow"
		case http.StatusText(status) != "":
			message = http.StatusText(status)
		default:
			message = fmt.Sprintf("HTTP %d", status)
		}
	}
	e := &APIError{
		StatusCode: status,
		Code:       bodyString(body, "code"),
		Message:    message,
		RequestID:  resp.RequestID(),
		Method:     method,
		Path:       path,
		Response:   resp,
	}
	if upgrade := bodyString(body, "upgrade_url"); upgrade != "" {
		if strings.HasPrefix(upgrade, "/") {
			upgrade = siteURL + upgrade
		}
		e.UpgradeURL = upgrade
	}
	switch status {
	case http.StatusForbidden:
		e.Feature = bodyString(body, "feature")
		e.RequiredTier = bodyString(body, "required_tier")
		e.EarliestAvailableDate = bodyString(body, "earliest_available_date")
		e.HistoryDaysLimit = bodyInt(body, "history_days_limit")
	case http.StatusTooManyRequests:
		e.LimitType = classifyRateLimit(body, resp)
		e.RetryAfter, _ = resp.RetryAfter()
		e.Limit = bodyInt(body, "limit")
		e.Used = bodyInt(body, "used")
	}
	return e
}

var keyInURL = regexp.MustCompile(`(?i)([?&]key=)[^&\s"'<>]+`)

// redact removes an API key from text, wherever it appears, including key= in a URL.
func redact(text, apiKey string) string {
	out := keyInURL.ReplaceAllString(text, "${1}[redacted]")
	if apiKey != "" {
		out = strings.ReplaceAll(out, apiKey, "[redacted]")
		// A key can also appear escaped, as it travels in a URL.
		if escaped := url.QueryEscape(apiKey); escaped != apiKey {
			out = strings.ReplaceAll(out, escaped, "[redacted]")
		}
	}
	return out
}
