package therundown

import (
	"context"
	"errors"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// emptyObject is the shortest valid answer for most calls.
const emptyObject = `{}`

// requestFor runs one call against a fresh server that answers with an empty object and
// returns the request the server saw.
func requestFor(t *testing.T, call func(c *Client) error, opts ...Option) recordedRequest {
	t.Helper()
	srv := newScripted(t, ok(emptyObject))
	c, _ := newTestClient(t, srv.URL, opts...)
	if err := call(c); err != nil {
		t.Fatal(err)
	}
	return srv.only(t)
}

// TestOptionalParameters covers what the contract table does not: values that are easy to drop
// and fields that are not set.
func TestOptionalParameters(t *testing.T) {
	ctx := context.Background()
	list := func(params *EventsListParams) func(c *Client) error {
		return func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026-12-06", params)) }
	}
	history := func(params *MarketsHistoryParams) func(c *Client) error {
		return func(c *Client) error { return errOf(c.Markets.History(ctx, "e1", params)) }
	}
	east, west := time.FixedZone("IST", 5*3600+1800), time.FixedZone("PST", -8*3600)
	cases := []struct {
		name string
		call func(c *Client) error
		want [][2]string
	}{
		{"an explicit zero and false are sent, unset fields are not",
			list(&EventsListParams{Offset: Int64(0), HideClosed: Bool(false)}),
			[][2]string{{"offset", "0"}, {"hide_closed", "false"}}},
		{"negative and large integers",
			list(&EventsListParams{Offset: Int64(-300), MarketIDs: []int64{9007199254740993, -1}}),
			[][2]string{{"offset", "-300"}, {"market_ids", "9007199254740993,-1"}}},
		{"empty lists are not sent",
			list(&EventsListParams{MarketIDs: []int64{}, EventStatus: []string{}, Include: []EventInclude{}}),
			nil},
		{"a flag sent as 1 or 0",
			func(c *Client) error {
				return errOf(c.Markets.Available(ctx, 4, "2026-12-06", &MarketsAvailableParams{IncludeCounts: Bool(false)}))
			},
			[][2]string{{"include_counts", "0"}}},
		{"a flag sent only when true",
			func(c *Client) error {
				return errOf(c.Sports.DatesForSports(ctx, []int64{4}, &SportsDatesForSportsParams{ExcludeCanceled: false}))
			},
			[][2]string{{"sport_ids", "4"}}},
		{"a time is sent in UTC",
			history(&MarketsHistoryParams{From: time.Date(2026, 12, 6, 10, 30, 0, 0, east), To: time.Date(2026, 12, 6, 23, 59, 59, 0, west)}),
			[][2]string{{"from", "2026-12-06T05:00:00Z"}, {"to", "2026-12-07T07:59:59Z"}}},
		{"a fraction of a second is kept, a zero time is not sent",
			history(&MarketsHistoryParams{To: time.Date(2026, 12, 6, 10, 30, 0, 500000000, time.UTC)}),
			[][2]string{{"to", "2026-12-06T10:30:00.5Z"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := requestFor(t, tc.call).Query; !slices.Equal(got, tc.want) {
				t.Errorf("query = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestQuerySpecialCharacters(t *testing.T) {
	ctx := context.Background()
	values := []string{
		"a b",
		"a&b=c",
		"plus+sign",
		"100%",
		"%41",
		"slash/and?question#hash",
		"café 世界",
		"semi;colon,comma",
		"quote\"apostrophe'",
		"back\\slash",
		"new\nline",
		"~tilde-dot._",
	}
	for _, v := range values {
		t.Run("value "+strings.NewReplacer("\n", `\n`).Replace(v), func(t *testing.T) {
			req := requestFor(t, func(c *Client) error {
				return errOf(c.Promotions.List(ctx, &PromotionsListParams{EventID: v, Cursor: v}))
			})
			if got := req.values("event_id"); !reflect.DeepEqual(got, []string{v}) {
				t.Errorf("event_id = %q, want %q", got, v)
			}
			if got := req.values("cursor"); !reflect.DeepEqual(got, []string{v}) {
				t.Errorf("cursor = %q, want %q", got, v)
			}
			if len(req.Query) != 2 {
				t.Errorf("a special character split the query: %v", req.Query)
			}
		})
	}
	t.Run("WithQuery names and values are escaped too", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error {
			return errOf(c.Sports.List(ctx, WithQuery("a b&c", "x=y&z"), WithQuery("plain", "")))
		})
		want := [][2]string{{"a b&c", "x=y&z"}, {"plain", ""}}
		if !slices.Equal(req.Query, want) {
			t.Errorf("query = %v, want %v", req.Query, want)
		}
	})
	t.Run("a repeated WithQuery name is sent twice", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error {
			return errOf(c.Sports.List(ctx, WithQuery("x", "1"), WithQuery("x", "2")))
		})
		if got := req.values("x"); !reflect.DeepEqual(got, []string{"1", "2"}) {
			t.Errorf("x = %q", got)
		}
	})
}

func TestPathArgumentsStayOneSegment(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name, id, wantEscaped string
	}{
		{"plain", "evt-1", "evt-1"},
		{"a slash", "a/b", "a%2Fb"},
		{"a space", "a b", "a%20b"},
		{"a question mark", "a?b=c", "a%3Fb=c"},
		{"a hash", "a#b", "a%23b"},
		{"a percent sign", "a%b", "a%25b"},
		{"an escaped slash already in the text", "a%2Fb", "a%252Fb"},
		{"all of them", "x/y z?q#h%", "x%2Fy%20z%3Fq%23h%25"},
		{"a non-ASCII id", "café", "caf%C3%A9"},
		{"a backslash", `a\b`, "a%5Cb"},
		{"a semicolon", "a;b", "a%3Bb"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := requestFor(t, func(c *Client) error { return errOf(c.Events.Get(ctx, tc.id, nil)) })
			if want := "/api/v2/events/" + tc.wantEscaped; req.Path != want {
				t.Errorf("path = %q, want %q", req.Path, want)
			}
			if req.RawQuery != "" {
				t.Errorf("the id leaked into the query: %q", req.RawQuery)
			}
			// The same id must reach the server as the same text once decoded.
			decoded, err := url.PathUnescape(strings.TrimPrefix(req.Path, "/api/v2/events/"))
			if err != nil || decoded != tc.id {
				t.Errorf("decoded id = %q (%v), want %q", decoded, err, tc.id)
			}
		})
	}
	t.Run("a date argument is escaped as well", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026/12 06", nil)) })
		if req.Path != "/api/v2/sports/4/events/2026%2F12%2006" {
			t.Errorf("path = %q", req.Path)
		}
	})
}

// TestEmptyRequiredArgumentsAreRejected makes one call for each kind of required argument. The
// client has no key, so a missing argument must also be reported before a missing key.
func TestEmptyRequiredArgumentsAreRejected(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		argument string
		call     func(c *Client) (any, *Response, error)
	}{
		{"eventID", func(c *Client) (any, *Response, error) { return c.Events.Get(ctx, "", nil) }},
		{"date", func(c *Client) (any, *Response, error) { return c.Events.List(ctx, 4, "", nil) }},
		{"lastID", func(c *Client) (any, *Response, error) { return c.Markets.Delta(ctx, "", nil) }},
		{"tournament", func(c *Client) (any, *Response, error) { return c.Public.Tournament(ctx, "", nil) }},
		{"sportIDs", func(c *Client) (any, *Response, error) { return c.Sports.DatesForSports(ctx, nil, nil) }},
		{"marketLinePriceIDs", func(c *Client) (any, *Response, error) { return c.Markets.PriceHistory(ctx, []int64{}, nil) }},
		{"eventIDs", func(c *Client) (any, *Response, error) { return c.V1.Lines.Best(ctx, []string{}, nil) }},
		{"body", func(c *Client) (any, *Response, error) { return c.Odds.ParlayBook(ctx, nil, nil) }},
	} {
		t.Run(tc.argument, func(t *testing.T) {
			srv := newScripted(t)
			c, _ := newKeylessClient(t, srv.URL)
			out, resp, err := tc.call(c)
			if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), tc.argument+" must") {
				t.Errorf("err = %v, want ErrInvalidArgument that names %s", err, tc.argument)
			}
			if !reflect.ValueOf(out).IsNil() || resp != nil || srv.count() != 0 {
				t.Errorf("out = %v, resp = %v, requests = %d, want none", out, resp, srv.count())
			}
		})
	}
}
