package therundown

import (
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// A Response holds the details of one HTTP response: the status, the headers, the raw body,
// and the usage figures the API reports in headers.
//
// The methods read headers. Those that return a second value report with it whether the API
// sent the header at all, because 0 is a real value for most of them.
type Response struct {
	// StatusCode is the HTTP status code.
	StatusCode int
	// Header holds every response header.
	Header http.Header
	// Body is the response body as the API sent it. Decode it yourself to read a field this
	// version of the package does not know.
	Body []byte
	// Retries is how many times the call was retried before this response arrived.
	Retries int
}

func (r *Response) text(name string) string {
	if r == nil {
		return ""
	}
	return strings.TrimSpace(r.Header.Get(name))
}

var integerHeader = regexp.MustCompile(`^-?[0-9]+$`)

func (r *Response) integer(name string) (int64, bool) {
	value := r.text(name)
	if !integerHeader.MatchString(value) {
		return 0, false
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		// Too large for an int64.
		return 0, false
	}
	return n, true
}

// RequestID returns an id for this request, from X-Request-Id or else CF-Ray. Quote it to
// support. It is empty when the response has neither header.
func (r *Response) RequestID() string {
	if id := r.text("X-Request-Id"); id != "" {
		return id
	}
	return r.text("CF-Ray")
}

// Tier returns the key's plan (X-Tier), or "" when the header is absent.
func (r *Response) Tier() string { return r.text("X-Tier") }

// DataPoints returns the data points this response used (X-Datapoints).
func (r *Response) DataPoints() (int64, bool) { return r.integer("X-Datapoints") }

// DataPointsUsed returns the data points used in the current window (X-Datapoints-Used).
func (r *Response) DataPointsUsed() (int64, bool) { return r.integer("X-Datapoints-Used") }

// DataPointsRemaining returns the data points left in the current window
// (X-Datapoints-Remaining).
func (r *Response) DataPointsRemaining() (int64, bool) { return r.integer("X-Datapoints-Remaining") }

// DataPointsLimit returns the data points included in the current window (X-Datapoints-Limit).
func (r *Response) DataPointsLimit() (int64, bool) { return r.integer("X-Datapoints-Limit") }

// DataPointsPeriod returns the window: daily, weekly or monthly (X-Datapoints-Period). It is
// empty when the header is absent.
func (r *Response) DataPointsPeriod() string { return r.text("X-Datapoints-Period") }

// DataPointsReset returns when the current window resets, as the API sends it
// (X-Datapoints-Reset). It is empty when the header is absent.
func (r *Response) DataPointsReset() string { return r.text("X-Datapoints-Reset") }

// RateLimit returns the requests per second allowed for the key (X-Rate-Limit).
func (r *Response) RateLimit() (int64, bool) { return r.integer("X-Rate-Limit") }

// DataDelaySeconds returns the delay applied to the data for this key, in seconds
// (X-Data-Delay-Seconds). A delay of 0 means real-time data.
func (r *Response) DataDelaySeconds() (int64, bool) { return r.integer("X-Data-Delay-Seconds") }

// RetryAfter returns how long to wait before trying again (Retry-After). The header may be a
// number of seconds or an HTTP date.
func (r *Response) RetryAfter() (time.Duration, bool) {
	if r == nil {
		return 0, false
	}
	return parseRetryAfter(r.Header.Get("Retry-After"), time.Now())
}

var secondsHeader = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

// parseRetryAfter reads Retry-After: a number of seconds, or an HTTP date turned into the time
// from now until then (never below 0).
func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if secondsHeader.MatchString(value) {
		seconds, err := strconv.ParseFloat(value, 64)
		if err != nil || seconds > 1e9 {
			return 0, false
		}
		return time.Duration(seconds * float64(time.Second)), true
	}
	when, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	return max(0, when.Sub(now)), true
}
