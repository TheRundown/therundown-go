package therundown

import (
	"context"
	"errors"
	"net/url"
	"reflect"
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

func TestQueryOrderAndLists(t *testing.T) {
	ctx := context.Background()
	t.Run("parameters keep the order the method sends them in", func(t *testing.T) {
		params := &EventsListParams{
			Include:    []EventInclude{EventIncludeTeams},
			MainLine:   Bool(true),
			Offset:     Int64(300),
			OddsFormat: "decimal",
			MarketIDs:  []int64{1, 2, 3},
		}
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026-12-06", params)) })
		want := [][2]string{{"odds_format", "decimal"}, {"offset", "300"}, {"market_ids", "1,2,3"}, {"main_line", "true"}, {"include", "teams"}}
		if !samePairs(req.Query, want) {
			t.Errorf("query = %v, want %v", req.Query, want)
		}
	})
	t.Run("lists are joined with commas and the comma arrives decoded", func(t *testing.T) {
		params := &EventsListParams{
			MarketIDs:     []int64{1, 2, 3},
			AffiliateIDs:  []int64{19},
			EventStatus:   []string{"STATUS_SCHEDULED", "STATUS_FINAL"},
			ExcludeStatus: []string{"STATUS_CANCELED"},
		}
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026-12-06", params)) })
		for name, want := range map[string]string{
			"market_ids":     "1,2,3",
			"affiliate_ids":  "19",
			"event_status":   "STATUS_SCHEDULED,STATUS_FINAL",
			"exclude_status": "STATUS_CANCELED",
		} {
			if got := req.values(name); len(got) != 1 || got[0] != want {
				t.Errorf("%s = %q, want one value %q", name, got, want)
			}
		}
		parsed, _ := url.ParseQuery(req.RawQuery)
		if parsed.Get("market_ids") != "1,2,3" {
			t.Errorf("parsed market_ids = %q", parsed.Get("market_ids"))
		}
	})
	t.Run("an empty list sends nothing", func(t *testing.T) {
		params := &EventsListParams{MarketIDs: []int64{}, EventStatus: []string{}, Include: []EventInclude{}}
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026-12-06", params)) })
		if req.RawQuery != "" {
			t.Errorf("query = %q, want none", req.RawQuery)
		}
	})
	t.Run("a named-value list is repeated, not joined", func(t *testing.T) {
		params := &EventsListParams{Include: []EventInclude{EventIncludeTeams, EventIncludeAllPeriods}}
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026-12-06", params)) })
		want := [][2]string{{"include", "teams"}, {"include", "all_periods"}}
		if !samePairs(req.Query, want) {
			t.Errorf("query = %v, want %v", req.Query, want)
		}
		if strings.Contains(req.RawQuery, "%2C") || strings.Contains(req.RawQuery, ",") {
			t.Errorf("raw query %q holds a comma", req.RawQuery)
		}
	})
	t.Run("ListByDate repeats include too", func(t *testing.T) {
		params := &EventsListByDateParams{Include: []EventInclude{EventIncludeAllPeriods, EventIncludeTeams}}
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.ListByDate(ctx, "2026-12-06", params)) })
		if got := req.values("include"); !reflect.DeepEqual(got, []string{"all_periods", "teams"}) {
			t.Errorf("include = %q", got)
		}
	})
	t.Run("a list of named values that is comma-joined", func(t *testing.T) {
		params := &ReferenceAffiliatesParams{Include: []AffiliateInclude{AffiliateIncludeSports, AffiliateIncludeRegions}}
		req := requestFor(t, func(c *Client) error { return errOf(c.Reference.Affiliates(ctx, params)) })
		if got := req.values("include"); !reflect.DeepEqual(got, []string{"sports,regions"}) {
			t.Errorf("include = %q, want one value sports,regions", got)
		}
	})
	t.Run("a nil params pointer sends no query", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026-12-06", nil)) })
		if req.RawQuery != "" {
			t.Errorf("query = %q", req.RawQuery)
		}
	})
}

func TestQueryScalars(t *testing.T) {
	ctx := context.Background()
	t.Run("booleans are true or false, and an explicit false is sent", func(t *testing.T) {
		params := &EventsListParams{MainLine: Bool(true), HideClosed: Bool(false), IncludeLive: Bool(false)}
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026-12-06", params)) })
		want := [][2]string{{"main_line", "true"}, {"hide_closed", "false"}, {"include_live", "false"}}
		if !samePairs(req.Query, want) {
			t.Errorf("query = %v, want %v", req.Query, want)
		}
	})
	t.Run("a nil bool is not sent", func(t *testing.T) {
		params := &EventsListParams{MainLine: nil, HideClosed: Bool(true)}
		req := requestFor(t, func(c *Client) error { return errOf(c.Events.List(ctx, 4, "2026-12-06", params)) })
		if got := req.names(); !reflect.DeepEqual(got, []string{"hide_closed"}) {
			t.Errorf("names = %v", got)
		}
	})
	t.Run("flag01 sends 1 and 0", func(t *testing.T) {
		params := &MarketsAvailableParams{HideClosedMarkets: Bool(true), IncludeCounts: Bool(false)}
		req := requestFor(t, func(c *Client) error { return errOf(c.Markets.Available(ctx, 4, "2026-12-06", params)) })
		want := [][2]string{{"hide_closed_markets", "1"}, {"include_counts", "0"}}
		if !samePairs(req.Query, want) {
			t.Errorf("query = %v, want %v", req.Query, want)
		}
	})
	t.Run("a nil flag01 is not sent", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error {
			return errOf(c.Markets.Available(ctx, 4, "2026-12-06", &MarketsAvailableParams{}))
		})
		if req.RawQuery != "" {
			t.Errorf("query = %q", req.RawQuery)
		}
	})
	t.Run("flagTrue is sent when true and left out when false", func(t *testing.T) {
		on := requestFor(t, func(c *Client) error {
			return errOf(c.Sports.DatesForSports(ctx, []int64{4, 2}, &SportsDatesForSportsParams{ExcludeCanceled: true}))
		})
		want := [][2]string{{"sport_ids", "4,2"}, {"exclude_canceled", "true"}}
		if !samePairs(on.Query, want) {
			t.Errorf("true: query = %v, want %v", on.Query, want)
		}
		off := requestFor(t, func(c *Client) error {
			return errOf(c.Sports.DatesForSports(ctx, []int64{4}, &SportsDatesForSportsParams{ExcludeCanceled: false}))
		})
		if got := off.names(); !reflect.DeepEqual(got, []string{"sport_ids"}) {
			t.Errorf("false: names = %v", got)
		}
	})
	t.Run("an explicit Int64(0) is sent and a nil integer is not", func(t *testing.T) {
		zero := requestFor(t, func(c *Client) error {
			return errOf(c.Events.List(ctx, 4, "2026-12-06", &EventsListParams{Offset: Int64(0)}))
		})
		if got := zero.values("offset"); !reflect.DeepEqual(got, []string{"0"}) {
			t.Errorf("offset = %q, want 0", got)
		}
		none := requestFor(t, func(c *Client) error {
			return errOf(c.Events.List(ctx, 4, "2026-12-06", &EventsListParams{Offset: nil}))
		})
		if len(none.values("offset")) != 0 {
			t.Errorf("a nil offset was sent: %q", none.RawQuery)
		}
	})
	t.Run("negative and large integers", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error {
			return errOf(c.Events.List(ctx, 4, "2026-12-06", &EventsListParams{Offset: Int64(-300), MarketIDs: []int64{9007199254740993, -1}}))
		})
		if got := req.values("offset"); !reflect.DeepEqual(got, []string{"-300"}) {
			t.Errorf("offset = %q", got)
		}
		if got := req.values("market_ids"); !reflect.DeepEqual(got, []string{"9007199254740993,-1"}) {
			t.Errorf("market_ids = %q", got)
		}
	})
	t.Run("an empty string is not sent", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error {
			return errOf(c.Promotions.List(ctx, &PromotionsListParams{Cursor: "", EventID: "e1"}))
		})
		if got := req.names(); !reflect.DeepEqual(got, []string{"event_id"}) {
			t.Errorf("names = %v", got)
		}
	})
}

func TestQueryTimes(t *testing.T) {
	ctx := context.Background()
	t.Run("a zero time is omitted", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error { return errOf(c.Markets.History(ctx, "e1", &MarketsHistoryParams{})) })
		if req.RawQuery != "" {
			t.Errorf("query = %q", req.RawQuery)
		}
	})
	t.Run("a time in another zone is sent as RFC 3339 in UTC", func(t *testing.T) {
		zone := time.FixedZone("IST", 5*3600+1800)
		from := time.Date(2026, 12, 6, 10, 30, 0, 0, zone)
		to := time.Date(2026, 12, 6, 23, 59, 59, 0, time.FixedZone("PST", -8*3600))
		req := requestFor(t, func(c *Client) error {
			return errOf(c.Markets.History(ctx, "e1", &MarketsHistoryParams{From: from, To: to}))
		})
		want := [][2]string{{"from", "2026-12-06T05:00:00Z"}, {"to", "2026-12-07T07:59:59Z"}}
		if !samePairs(req.Query, want) {
			t.Errorf("query = %v, want %v", req.Query, want)
		}
	})
	t.Run("fractional seconds are kept and trimmed", func(t *testing.T) {
		from := time.Date(2026, 12, 6, 10, 30, 0, 123456789, time.UTC)
		to := time.Date(2026, 12, 6, 10, 30, 0, 500000000, time.UTC)
		req := requestFor(t, func(c *Client) error {
			return errOf(c.Markets.History(ctx, "e1", &MarketsHistoryParams{From: from, To: to}))
		})
		want := [][2]string{{"from", "2026-12-06T10:30:00.123456789Z"}, {"to", "2026-12-06T10:30:00.5Z"}}
		if !samePairs(req.Query, want) {
			t.Errorf("query = %v, want %v", req.Query, want)
		}
	})
	t.Run("only one bound set", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error {
			return errOf(c.Markets.History(ctx, "e1", &MarketsHistoryParams{To: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}))
		})
		if got := req.names(); !reflect.DeepEqual(got, []string{"to"}) {
			t.Errorf("names = %v", got)
		}
	})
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
		if !samePairs(req.Query, want) {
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
	t.Run("an id in the middle of a path", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error { return errOf(c.Markets.History(ctx, "a/b", nil)) })
		if req.Path != "/api/v2/events/a%2Fb/markets/history" {
			t.Errorf("path = %q", req.Path)
		}
	})
	t.Run("an integer path argument, negative too", func(t *testing.T) {
		req := requestFor(t, func(c *Client) error { return errOf(c.Teams.Get(ctx, -4)) })
		if !strings.Contains(req.Path, "/teams/-4") {
			t.Errorf("path = %q", req.Path)
		}
	})
}

func TestEmptyRequiredArgumentsAreRejected(t *testing.T) {
	ctx := context.Background()
	calls := map[string]func(c *Client) error{
		"Events.List date":                func(c *Client) error { return errOf(c.Events.List(ctx, 4, "", nil)) },
		"Events.ListByDate date":          func(c *Client) error { return errOf(c.Events.ListByDate(ctx, "", nil)) },
		"Events.Get eventID":              func(c *Client) error { return errOf(c.Events.Get(ctx, "", nil)) },
		"Events.Openers date":             func(c *Client) error { return errOf(c.Events.Openers(ctx, 4, "", nil)) },
		"Events.Closing date":             func(c *Client) error { return errOf(c.Events.Closing(ctx, 4, "", nil)) },
		"Events.OpenersForEvent eventID":  func(c *Client) error { return errOf(c.Events.OpenersForEvent(ctx, "", nil)) },
		"Events.ClosingForEvent eventID":  func(c *Client) error { return errOf(c.Events.ClosingForEvent(ctx, "", nil)) },
		"Events.BestLine eventID":         func(c *Client) error { return errOf(c.Events.BestLine(ctx, "", nil)) },
		"Events.Plays eventID":            func(c *Client) error { return errOf(c.Events.Plays(ctx, "", nil)) },
		"Events.Delta lastID":             func(c *Client) error { return errOf(c.Events.Delta(ctx, "", nil)) },
		"Futures.Get eventID":             func(c *Client) error { return errOf(c.Futures.Get(ctx, 4, "", nil)) },
		"Markets.Available date":          func(c *Client) error { return errOf(c.Markets.Available(ctx, 4, "", nil)) },
		"Markets.AvailableByDate date":    func(c *Client) error { return errOf(c.Markets.AvailableByDate(ctx, "", nil)) },
		"Markets.ForEvent eventID":        func(c *Client) error { return errOf(c.Markets.ForEvent(ctx, "", nil)) },
		"Markets.History eventID":         func(c *Client) error { return errOf(c.Markets.History(ctx, "", nil)) },
		"Markets.Opening eventID":         func(c *Client) error { return errOf(c.Markets.Opening(ctx, "", nil)) },
		"Markets.LineHistory eventID":     func(c *Client) error { return errOf(c.Markets.LineHistory(ctx, "", 1, nil)) },
		"Markets.PriceHistory ids":        func(c *Client) error { return errOf(c.Markets.PriceHistory(ctx, nil, nil)) },
		"Markets.PriceHistory empty ids":  func(c *Client) error { return errOf(c.Markets.PriceHistory(ctx, []int64{}, nil)) },
		"Markets.Participants eventID":    func(c *Client) error { return errOf(c.Markets.Participants(ctx, "", nil)) },
		"Markets.Delta lastID":            func(c *Client) error { return errOf(c.Markets.Delta(ctx, "", nil)) },
		"Odds.BestLine eventID":           func(c *Client) error { return errOf(c.Odds.BestLine(ctx, "", 1, nil)) },
		"Odds.BestLineForEvent eventID":   func(c *Client) error { return errOf(c.Odds.BestLineForEvent(ctx, "", 1, nil)) },
		"Odds.BestLines date":             func(c *Client) error { return errOf(c.Odds.BestLines(ctx, 4, "", 1, nil)) },
		"Odds.Consensus eventID":          func(c *Client) error { return errOf(c.Odds.Consensus(ctx, "", nil)) },
		"Odds.ConsensusForEvent eventID":  func(c *Client) error { return errOf(c.Odds.ConsensusForEvent(ctx, "", nil)) },
		"Odds.ConsensusByDate date":       func(c *Client) error { return errOf(c.Odds.ConsensusByDate(ctx, 4, "", nil)) },
		"Odds.SteamersByDate date":        func(c *Client) error { return errOf(c.Odds.SteamersByDate(ctx, 4, "", nil)) },
		"Odds.OutliersByDate date":        func(c *Client) error { return errOf(c.Odds.OutliersByDate(ctx, 4, "", 3, nil)) },
		"Odds.ParlayBook nil body":        func(c *Client) error { return errOf(c.Odds.ParlayBook(ctx, nil, nil)) },
		"Odds.BestParlayBook nil body":    func(c *Client) error { return errOf(c.Odds.BestParlayBook(ctx, nil, nil)) },
		"Sports.DatesForSports nil ids":   func(c *Client) error { return errOf(c.Sports.DatesForSports(ctx, nil, nil)) },
		"Sports.DatesForSports empty ids": func(c *Client) error { return errOf(c.Sports.DatesForSports(ctx, []int64{}, nil)) },
		"Public.ScheduleEvent eventID":    func(c *Client) error { return errOf(c.Public.ScheduleEvent(ctx, 4, "", nil)) },
		"Public.Tournament name":          func(c *Client) error { return errOf(c.Public.Tournament(ctx, "", nil)) },
		"Stats.ForEvent eventID":          func(c *Client) error { return errOf(c.Stats.ForEvent(ctx, "", nil)) },
		"Stats.PlayersForEvent eventID":   func(c *Client) error { return errOf(c.Stats.PlayersForEvent(ctx, "", nil)) },
		"V1.Events.List date":             func(c *Client) error { return errOf(c.V1.Events.List(ctx, 4, "", nil)) },
		"V1.Events.Get eventID":           func(c *Client) error { return errOf(c.V1.Events.Get(ctx, "", nil)) },
		"V1.Events.GetByLine eventID":     func(c *Client) error { return errOf(c.V1.Events.GetByLine(ctx, "", 1, nil)) },
		"V1.Events.Openers date":          func(c *Client) error { return errOf(c.V1.Events.Openers(ctx, 4, "", nil)) },
		"V1.Events.Closing date":          func(c *Client) error { return errOf(c.V1.Events.Closing(ctx, 4, "", nil)) },
		"V1.Events.Delta lastID":          func(c *Client) error { return errOf(c.V1.Events.Delta(ctx, "", nil)) },
		"V1.Events.DeltaV2 lastID":        func(c *Client) error { return errOf(c.V1.Events.DeltaV2(ctx, "", nil)) },
		"V1.Lines.Best nil ids":           func(c *Client) error { return errOf(c.V1.Lines.Best(ctx, nil, nil)) },
		"V1.Lines.Best empty ids":         func(c *Client) error { return errOf(c.V1.Lines.Best(ctx, []string{}, nil)) },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			srv := newScripted(t)
			c, sl := newTestClient(t, srv.URL)
			err := call(c)
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("err = %v, want ErrInvalidArgument", err)
			}
			var apiErr *APIError
			if errors.As(err, &apiErr) {
				t.Error("a validation error must not be an *APIError")
			}
			if srv.count() != 0 || len(sl.waits()) != 0 {
				t.Errorf("requests = %d, waits = %v, want none", srv.count(), sl.waits())
			}
		})
	}
	t.Run("the response of a rejected call is nil", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL)
		out, resp, err := c.Odds.ParlayBook(ctx, nil, nil)
		if out != nil || resp != nil || !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("out = %v, resp = %v, err = %v", out, resp, err)
		}
	})
	t.Run("a missing argument is reported before a missing key", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newKeylessClient(t, srv.URL)
		err := errOf(c.Events.Get(ctx, "", nil))
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("err = %v, want ErrInvalidArgument", err)
		}
	})
	t.Run("the error names the argument", func(t *testing.T) {
		srv := newScripted(t)
		c, _ := newTestClient(t, srv.URL)
		err := errOf(c.Events.Get(ctx, "", nil))
		if err == nil || !strings.Contains(err.Error(), "eventID") {
			t.Errorf("err = %v, want it to name eventID", err)
		}
	})
}
