package therundown

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// A query collects query parameters in the order they are added. Unset values add nothing.
type query struct {
	pairs [][2]string
}

func (q *query) add(name, value string) {
	q.pairs = append(q.pairs, [2]string{name, value})
}

// str adds a text parameter. An empty string adds nothing.
func (q *query) str(name, value string) {
	if value != "" {
		q.add(name, value)
	}
}

// int adds an integer parameter. A nil pointer adds nothing.
func (q *query) int(name string, value *int64) {
	if value != nil {
		q.add(name, strconv.FormatInt(*value, 10))
	}
}

// float adds a number parameter. A nil pointer adds nothing.
func (q *query) float(name string, value *float64) {
	if value != nil {
		q.add(name, strconv.FormatFloat(*value, 'f', -1, 64))
	}
}

// boolean adds a parameter sent as true or false. A nil pointer adds nothing.
func (q *query) boolean(name string, value *bool) {
	if value != nil {
		q.add(name, strconv.FormatBool(*value))
	}
}

// flag01 adds a parameter sent as 1 or 0. A nil pointer adds nothing.
func (q *query) flag01(name string, value *bool) {
	if value == nil {
		return
	}
	if *value {
		q.add(name, "1")
	} else {
		q.add(name, "0")
	}
}

// flagTrue adds a switch the API reads only when it is true. False adds nothing.
func (q *query) flagTrue(name string, value bool) {
	if value {
		q.add(name, "true")
	}
}

// ints adds a list sent as one comma-separated value. An empty list adds nothing.
func (q *query) ints(name string, values []int64) {
	if len(values) == 0 {
		return
	}
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = strconv.FormatInt(v, 10)
	}
	q.add(name, strings.Join(parts, ","))
}

// strs adds a list sent as one comma-separated value. An empty list adds nothing.
func (q *query) strs(name string, values []string) {
	if len(values) > 0 {
		q.add(name, strings.Join(values, ","))
	}
}

// time adds a point in time as an RFC 3339 string in UTC. A zero time adds nothing.
func (q *query) time(name string, value time.Time) {
	if !value.IsZero() {
		q.add(name, value.UTC().Format(time.RFC3339Nano))
	}
}

// addCSV adds a list of named values as one comma-separated value.
func addCSV[T ~string](q *query, name string, values []T) {
	if len(values) == 0 {
		return
	}
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = string(v)
	}
	q.add(name, strings.Join(parts, ","))
}

// addRepeated adds a list as a repeated parameter: include=teams&include=all_periods.
func addRepeated[T ~string](q *query, name string, values []T) {
	for _, v := range values {
		q.add(name, string(v))
	}
}

// encode returns the query string, without a leading question mark.
func (q *query) encode() string {
	var b strings.Builder
	for i, pair := range q.pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(url.QueryEscape(pair[0]))
		b.WriteByte('=')
		b.WriteString(url.QueryEscape(pair[1]))
	}
	return b.String()
}

// pathInt formats an integer path argument.
func pathInt(v int64) string { return strconv.FormatInt(v, 10) }

// pathSegment escapes a text path argument so it stays one path segment.
func pathSegment(v string) string { return url.PathEscape(v) }

// missingArgument is the error for a required argument that is empty.
func missingArgument(name string) error {
	return fmt.Errorf("%w: %s must not be empty", ErrInvalidArgument, name)
}
