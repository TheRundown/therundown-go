package therundown

import (
	"context"
	"fmt"
	"iter"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// paged starts a server that answers each cursor, the value of one parameter, with its page. The
// cursor "" is a request without one. A cursor that has no page gets a 404.
func paged(t *testing.T, param string, pages map[string]string) *testServer {
	return newServer(t, func(w http.ResponseWriter, r *http.Request) {
		page, found := pages[r.URL.Query().Get(param)]
		if !found {
			w.WriteHeader(404)
		}
		fmt.Fprint(w, page)
	})
}

// futures is a page of futures: the cursor of the next page, and the ids of its events.
func futures(next string, ids ...string) string {
	events := make([]string, len(ids))
	for i, id := range ids {
		events[i] = fmt.Sprintf(`{"event_id":%q}`, id)
	}
	return fmt.Sprintf(`{"meta":{"next_cursor":%q},"events":[%s]}`, next, strings.Join(events, ","))
}

// walk returns the id of each item of a loop, and "error" for an error. It stops after ten.
func walk[T any](t *testing.T, items iter.Seq2[T, error], id func(T) string) string {
	t.Helper()
	var out []string
	for item, err := range items {
		if err == nil {
			out = append(out, id(item))
		} else if out = append(out, "error"); !reflect.ValueOf(item).IsNil() {
			t.Errorf("the error came with an item: %v", item)
		}
		if len(out) == 10 {
			break
		}
	}
	return strings.Join(out, " ")
}

func TestEachPagedEndpoint(t *testing.T) {
	futuresParams := &FuturesListParams{Cursor: "a", Limit: Int64(2)}
	historyParams := &MarketsHistoryParams{Cursor: "a", Limit: Int64(2)}
	promotionsParams := &PromotionsListParams{Cursor: "a", Limit: Int64(2)}
	scheduleParams := &V1SportsScheduleParams{LastEventUUID: "a", Limit: Int64(2)}
	extra := WithQuery("x", "1")
	for _, tc := range []struct {
		loop  func(c *Client) string
		param string
		pages map[string]string
		want  []string
	}{
		{
			func(c *Client) string {
				return walk(t, c.Futures.ListAll(background, 4, futuresParams, extra), (*FuturesEvent).GetEventID)
			},
			"cursor",
			map[string]string{"a": futures("b", "1", "2"), "b": futures("", "3")},
			[]string{"/api/v2/sports/4/futures?limit=2&cursor=a&x=1", "/api/v2/sports/4/futures?limit=2&cursor=b&x=1"},
		},
		{
			func(c *Client) string {
				return walk(t, c.Markets.HistoryAll(background, "e1", historyParams, extra), func(row *MarketLinePriceHistory) string { return fmt.Sprint(row.GetID()) })
			},
			"cursor",
			map[string]string{"a": `{"meta":{"next_cursor":"b"},"history":[{"id":1},{"id":2}]}`, "b": `{"meta":{"has_more":false},"history":[{"id":3}]}`},
			[]string{"/api/v2/events/e1/markets/history?limit=2&cursor=a&x=1", "/api/v2/events/e1/markets/history?limit=2&cursor=b&x=1"},
		},
		{
			func(c *Client) string {
				return walk(t, c.Promotions.ListAll(background, promotionsParams, extra), (*Promotion).GetPromoID)
			},
			"cursor",
			map[string]string{"a": `{"promotions":[{"promo_id":"1"},{"promo_id":"2"}],"next_cursor":"b"}`, "b": `{"promotions":[{"promo_id":"3"}],"next_cursor":null}`},
			[]string{"/api/v2/promotions?limit=2&cursor=a&x=1", "/api/v2/promotions?limit=2&cursor=b&x=1"},
		},
		// The V1 schedule has no cursor: a page starts after the last event of the one before.
		{
			func(c *Client) string {
				return walk(t, c.V1.Sports.ScheduleAll(background, 4, scheduleParams, extra), (*ScheduledEvent).GetEventUUID)
			},
			"last_event_uuid",
			map[string]string{"a": `{"schedules":[{"event_uuid":"1"},{"event_uuid":"2"}]}`, "2": `{"schedules":[{"event_uuid":"3"}]}`, "3": `{"schedules":[]}`},
			[]string{"/api/v1/sports/4/schedule?limit=2&last_event_uuid=a&x=1", "/api/v1/sports/4/schedule?limit=2&last_event_uuid=2&x=1", "/api/v1/sports/4/schedule?limit=2&last_event_uuid=3&x=1"},
		},
	} {
		server := paged(t, tc.param, tc.pages)
		// The second loop starts where the first did: the caller's parameters are unchanged.
		for range 2 {
			if got := tc.loop(server.client()); got != "1 2 3" {
				t.Errorf("%s: items = %s, want 1 2 3", tc.want[0], got)
			}
		}
		var got []string
		for _, r := range server.requests() {
			got = append(got, r.RequestURI)
		}
		if want := slices.Concat(tc.want, tc.want); !slices.Equal(got, want) {
			t.Errorf("requests = %q\n    want %q", got, want)
		}
	}
}

func TestWhereALoopEnds(t *testing.T) {
	type pages map[string]string
	for _, tc := range []struct {
		name, start string
		pages       pages
		want        string
	}{
		{"a page without items", "", pages{"": futures("b", "1"), "b": futures("c"), "c": futures("", "2")}, "1 2"},
		{"a page without a list", "", pages{"": futures("b", "1"), "b": `{"meta":{"next_cursor":"c"}}`, "c": futures("", "2")}, "1 2"},
		{"a page without items and the cursor just used", "", pages{"": futures("b", "1"), "b": futures("b")}, "1"},
		{"a page without a next cursor", "", pages{"": futures("b", "1"), "b": `{"events":[{"event_id":"2"}]}`}, "1 2"},
		{"the cursor just used", "", pages{"": futures("b", "1"), "b": futures("b", "2")}, "1 2"},
		{"an older cursor", "", pages{"": futures("b", "1"), "b": futures("c", "2"), "c": futures("b", "3")}, "1 2 3"},
		{"the cursor it started from", "a", pages{"a": futures("b", "1"), "b": futures("a", "2")}, "1 2"},
		{"an error at the start", "", nil, "error"},
		{"an error later", "", pages{"": futures("gone", "1")}, "1 error"},
	} {
		client := paged(t, "cursor", tc.pages).client()
		if got := walk(t, client.Futures.ListAll(background, 4, &FuturesListParams{Cursor: tc.start}), (*FuturesEvent).GetEventID); got != tc.want {
			t.Errorf("%s: items = %s, want %s", tc.name, got, tc.want)
		}
	}
}

// History can answer with a page that has no rows and still has older ones after it: the API
// works out the next cursor before it drops the rows that the plan may not see.
func TestHistoryReadsPastAPageWithoutRows(t *testing.T) {
	server := paged(t, "cursor", map[string]string{
		"":  `{"meta":{"has_more":true,"next_cursor":"b"},"history":[{"id":1}]}`,
		"b": `{"meta":{"has_more":true,"next_cursor":"c"},"history":[]}`,
		"c": `{"meta":{"has_more":false},"history":[{"id":2}]}`,
	})
	rows := server.client().Markets.HistoryAll(background, "e1", nil)
	if got := walk(t, rows, func(row *MarketLinePriceHistory) string { return fmt.Sprint(row.GetID()) }); got != "1 2" {
		t.Errorf("items = %s, want 1 2", got)
	}
	var got []string
	for _, r := range server.requests() {
		got = append(got, r.RequestURI)
	}
	want := []string{"/api/v2/events/e1/markets/history", "/api/v2/events/e1/markets/history?cursor=b", "/api/v2/events/e1/markets/history?cursor=c"}
	if !slices.Equal(got, want) {
		t.Errorf("requests = %q\n    want %q", got, want)
	}
}

func TestAPageIsAskedForWhenItIsNeeded(t *testing.T) {
	server := paged(t, "cursor", map[string]string{"": futures("b", "1", "2"), "b": futures("", "3")})
	ctx, cancel := context.WithCancel(background)
	defer cancel()
	events := server.client().Futures.ListAll(ctx, 4, nil)
	if n := len(server.requests()); n != 0 {
		t.Errorf("%d requests before the loop, want none", n)
	}
	left := 2
	for range events {
		if left--; left == 0 {
			break
		}
	}
	if n := len(server.requests()); n != 1 {
		t.Errorf("%d requests for the items of one page, want 1", n)
	}
	// The same loop starts again at the first page. Then the context ends.
	var last error
	for _, last = range events {
		cancel()
	}
	if n := len(server.requests()); n != 2 || last != context.Canceled {
		t.Errorf("%d requests and the error %v, want 2 and context.Canceled", n, last)
	}
}
