package therundown

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// A pagedServer answers by the value of one query parameter (the cursor), so a test can lay
// out a whole paged endpoint as a map from cursor to page. It records the cursor of every
// request, and the full requests.
type pagedServer struct {
	*httptest.Server
	param string
	mu    sync.Mutex
	pages map[string]*reply
	seen  []recordedRequest
}

// newPagedServer starts a server whose answer depends on the query parameter param. The key ""
// is the page for a request without it. An unknown cursor gets a 500 so a test notices.
func newPagedServer(t *testing.T, param string, pages map[string]*reply) *pagedServer {
	t.Helper()
	p := &pagedServer{param: param, pages: pages}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		cursor := r.URL.Query().Get(param)
		p.mu.Lock()
		p.seen = append(p.seen, recordedRequest{Method: r.Method, Path: r.URL.EscapedPath(), RawQuery: r.URL.RawQuery, Query: queryPairs(r.URL.RawQuery), Header: r.Header.Clone(), Body: body})
		rep, found := p.pages[cursor]
		p.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if !found {
			w.WriteHeader(500)
			fmt.Fprintf(w, `{"message":"no page for cursor %q"}`, cursor)
			return
		}
		status := rep.status
		if status == 0 {
			status = 200
		}
		w.WriteHeader(status)
		io.WriteString(w, rep.body)
	}))
	t.Cleanup(p.Server.Close)
	return p
}

// cursors returns the cursor each request carried, in order. A request with no cursor shows
// as "<none>".
func (p *pagedServer) cursors() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, r := range p.seen {
		if v := r.values(p.param); len(v) > 0 {
			out = append(out, v[0])
		} else {
			out = append(out, "<none>")
		}
	}
	return out
}

func (p *pagedServer) requests() []recordedRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]recordedRequest(nil), p.seen...)
}

// futuresPage is a futures page with the given event ids and next cursor ("" for none).
func futuresPage(next string, ids ...string) *reply {
	events := make([]string, len(ids))
	for i, id := range ids {
		events[i] = fmt.Sprintf(`{"event_id":%q}`, id)
	}
	meta := `{}`
	if next != "" {
		meta = fmt.Sprintf(`{"next_cursor":%q}`, next)
	}
	return ok(fmt.Sprintf(`{"meta":%s,"events":[%s]}`, meta, strings.Join(events, ",")))
}

// promotionsPage is a promotions page with the given ids and next cursor.
func promotionsPage(next string, ids ...string) *reply {
	items := make([]string, len(ids))
	for i, id := range ids {
		items[i] = fmt.Sprintf(`{"promo_id":%q}`, id)
	}
	tail := ""
	if next != "" {
		tail = fmt.Sprintf(`,"next_cursor":%q`, next)
	}
	return ok(fmt.Sprintf(`{"promotions":[%s]%s}`, strings.Join(items, ","), tail))
}

// schedulePage is a V1 schedule page with the given event uuids.
func schedulePage(uuids ...string) *reply {
	items := make([]string, len(uuids))
	for i, id := range uuids {
		items[i] = fmt.Sprintf(`{"event_uuid":%q}`, id)
	}
	return ok(fmt.Sprintf(`{"schedules":[%s]}`, strings.Join(items, ",")))
}

// collected is what a ListAll loop produced: the items, the errors and how many iterations ran.
type collected[T any] struct {
	items []T
	errs  []error
	loops int
}

func collect[T any](seq func(yield func(T, error) bool)) collected[T] {
	var out collected[T]
	seq(func(item T, err error) bool {
		out.loops++
		if err != nil {
			out.errs = append(out.errs, err)
			var zero T
			if !reflect.DeepEqual(item, zero) {
				// The contract is a zero item next to an error.
				out.errs = append(out.errs, fmt.Errorf("item %v returned next to an error", item))
			}
			return true
		}
		out.items = append(out.items, item)
		return true
	})
	return out
}

func futureIDs(events []*FuturesEvent) []string {
	var ids []string
	for _, e := range events {
		ids = append(ids, *e.EventID)
	}
	return ids
}

func TestFuturesListAll(t *testing.T) {
	ctx := context.Background()
	t.Run("follows meta.next_cursor from page to page", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{
			"":   futuresPage("c2", "e1", "e2"),
			"c2": futuresPage("c3", "e3"),
			"c3": futuresPage("", "e4", "e5"),
		})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if len(got.errs) != 0 {
			t.Fatal(got.errs)
		}
		if want := []string{"e1", "e2", "e3", "e4", "e5"}; !reflect.DeepEqual(futureIDs(got.items), want) {
			t.Errorf("ids = %v, want %v", futureIDs(got.items), want)
		}
		if want := []string{"<none>", "c2", "c3"}; !reflect.DeepEqual(srv.cursors(), want) {
			t.Errorf("cursors = %v, want %v", srv.cursors(), want)
		}
		for _, r := range srv.requests() {
			if r.Path != "/api/v2/sports/4/futures" || r.Method != "GET" {
				t.Errorf("request = %s %s", r.Method, r.Path)
			}
		}
	})
	t.Run("a start cursor in the params goes with the first request", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{
			"begin": futuresPage("next", "e1"),
			"next":  futuresPage("", "e2"),
		})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, &FuturesListParams{Cursor: "begin"}))
		if len(got.errs) != 0 || !reflect.DeepEqual(futureIDs(got.items), []string{"e1", "e2"}) {
			t.Fatalf("items = %v, errs = %v", futureIDs(got.items), got.errs)
		}
		if want := []string{"begin", "next"}; !reflect.DeepEqual(srv.cursors(), want) {
			t.Errorf("cursors = %v, want %v", srv.cursors(), want)
		}
	})
	t.Run("the caller's params are not modified", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{
			"begin": futuresPage("next", "e1"),
			"next":  futuresPage("", "e2"),
		})
		c, _ := newTestClient(t, srv.URL)
		params := &FuturesListParams{Cursor: "begin", Limit: Int64(1), MarketIDs: []int64{7}}
		before := *params
		collect(c.Futures.ListAll(ctx, 4, params))
		if params.Cursor != "begin" || !reflect.DeepEqual(*params, before) {
			t.Errorf("params changed: %+v, was %+v", *params, before)
		}
		for _, r := range srv.requests() {
			if got := r.values("limit"); !reflect.DeepEqual(got, []string{"1"}) {
				t.Errorf("limit on a page = %q, want 1 on every page", got)
			}
			if got := r.values("market_ids"); !reflect.DeepEqual(got, []string{"7"}) {
				t.Errorf("market_ids on a page = %q", got)
			}
		}
	})
	t.Run("a nil params pointer is fine", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("", "e1")})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if len(got.errs) != 0 || len(got.items) != 1 {
			t.Errorf("items = %d, errs = %v", len(got.items), got.errs)
		}
	})
	t.Run("it is lazy: no request until the loop starts", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("", "e1")})
		c, _ := newTestClient(t, srv.URL)
		_ = c.Futures.ListAll(ctx, 4, nil)
		if n := len(srv.requests()); n != 0 {
			t.Errorf("%d requests before the loop", n)
		}
	})
	t.Run("it can be run twice", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("c2", "e1"), "c2": futuresPage("", "e2")})
		c, _ := newTestClient(t, srv.URL)
		seq := c.Futures.ListAll(ctx, 4, nil)
		first, second := collect(seq), collect(seq)
		if len(first.items) != 2 || len(second.items) != 2 {
			t.Errorf("first %d items, second %d items, want 2 and 2", len(first.items), len(second.items))
		}
	})
	t.Run("per-call options reach every page", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("c2", "e1"), "c2": futuresPage("", "e2")})
		c, _ := newTestClient(t, srv.URL)
		collect(c.Futures.ListAll(ctx, 4, nil, WithQuery("extra", "1"), WithHeader("X-Page", "yes")))
		reqs := srv.requests()
		if len(reqs) != 2 {
			t.Fatalf("%d requests", len(reqs))
		}
		for i, r := range reqs {
			if got := r.values("extra"); !reflect.DeepEqual(got, []string{"1"}) || r.Header.Get("X-Page") != "yes" {
				t.Errorf("page %d: extra = %q, header = %q", i+1, got, r.Header.Get("X-Page"))
			}
		}
	})
}

func TestPaginationStopConditions(t *testing.T) {
	ctx := context.Background()
	t.Run("an empty next cursor stops the loop", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("", "e1", "e2")})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if len(got.items) != 2 || len(srv.requests()) != 1 {
			t.Errorf("items = %d, requests = %d", len(got.items), len(srv.requests()))
		}
	})
	t.Run("a null or empty next_cursor stops the loop", func(t *testing.T) {
		for _, meta := range []string{`{"next_cursor":null}`, `{"next_cursor":""}`, `{}`, `null`} {
			srv := newPagedServer(t, "cursor", map[string]*reply{"": ok(`{"meta":` + meta + `,"events":[{"event_id":"e1"}]}`)})
			c, _ := newTestClient(t, srv.URL)
			got := collect(c.Futures.ListAll(ctx, 4, nil))
			if len(got.items) != 1 || len(srv.requests()) != 1 || len(got.errs) != 0 {
				t.Errorf("meta %s: items = %d, requests = %d, errs = %v", meta, len(got.items), len(srv.requests()), got.errs)
			}
		}
	})
	t.Run("a page with no meta at all stops the loop", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": ok(`{"events":[{"event_id":"e1"}]}`)})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if len(got.items) != 1 || len(srv.requests()) != 1 {
			t.Errorf("items = %d, requests = %d", len(got.items), len(srv.requests()))
		}
	})
	t.Run("an empty page stops the loop even when it names a cursor", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{
			"":   futuresPage("c2", "e1"),
			"c2": futuresPage("c3"),
			"c3": futuresPage("", "never"),
		})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if !reflect.DeepEqual(futureIDs(got.items), []string{"e1"}) {
			t.Errorf("ids = %v", futureIDs(got.items))
		}
		if want := []string{"<none>", "c2"}; !reflect.DeepEqual(srv.cursors(), want) {
			t.Errorf("cursors = %v, want %v", srv.cursors(), want)
		}
	})
	t.Run("a page without an events field stops the loop", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": ok(`{"meta":{"next_cursor":"c2"}}`), "c2": futuresPage("", "never")})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if len(got.items) != 0 || len(srv.requests()) != 1 {
			t.Errorf("items = %d, requests = %d", len(got.items), len(srv.requests()))
		}
	})
	t.Run("a cursor that repeats stops the loop", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{
			"":   futuresPage("c1", "a"),
			"c1": futuresPage("c1", "b"),
		})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if !reflect.DeepEqual(futureIDs(got.items), []string{"a", "b"}) || len(srv.requests()) != 2 {
			t.Errorf("ids = %v, requests = %d", futureIDs(got.items), len(srv.requests()))
		}
	})
	t.Run("cursors that loop back to an earlier one stop the loop", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{
			"":   futuresPage("c1", "a"),
			"c1": futuresPage("c2", "b"),
			"c2": futuresPage("c1", "c"),
		})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if len(got.items) != 3 || len(srv.requests()) != 3 {
			t.Errorf("items = %d, requests = %d, want 3 and 3", len(got.items), len(srv.requests()))
		}
	})
}

func TestPaginationErrorsAndBreak(t *testing.T) {
	ctx := context.Background()
	t.Run("an error on a later page comes once, after the earlier items", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{
			"":   futuresPage("c2", "e1", "e2"),
			"c2": failure(500, `{"message":"boom"}`),
		})
		c, _ := newTestClient(t, srv.URL, WithMaxRetries(0))
		var order []string
		var gotErr error
		var errItem *FuturesEvent = &FuturesEvent{}
		for item, err := range c.Futures.ListAll(ctx, 4, nil) {
			if err != nil {
				order = append(order, "error")
				gotErr, errItem = err, item
				continue
			}
			order = append(order, *item.EventID)
		}
		if want := []string{"e1", "e2", "error"}; !reflect.DeepEqual(order, want) {
			t.Errorf("order = %v, want %v", order, want)
		}
		var apiErr *APIError
		if !errors.As(gotErr, &apiErr) || apiErr.StatusCode != 500 || apiErr.Message != "boom" {
			t.Errorf("err = %v", gotErr)
		}
		if errItem != nil {
			t.Errorf("the item next to the error is %v, want nil", errItem)
		}
		if n := len(srv.requests()); n != 2 {
			t.Errorf("%d requests, want 2: the loop must end after the error", n)
		}
	})
	t.Run("an error on the first page is the only iteration", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": failure(401, `{}`)})
		c, _ := newTestClient(t, srv.URL, WithMaxRetries(0))
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		if got.loops != 1 || len(got.errs) != 1 || !errors.Is(got.errs[0], ErrAuthentication) {
			t.Errorf("loops = %d, errs = %v", got.loops, got.errs)
		}
	})
	t.Run("an invalid argument is yielded as an error", func(t *testing.T) {
		c, _ := newTestClient(t, "http://127.0.0.1:1", WithMaxRetries(0))
		got := collect(c.Futures.ListAll(ctx, 4, nil, WithTimeout(-1)))
		if got.loops != 1 || len(got.errs) != 1 || !errors.Is(got.errs[0], ErrInvalidArgument) {
			t.Errorf("loops = %d, errs = %v", got.loops, got.errs)
		}
	})
	t.Run("a body that is not JSON on a later page is yielded as an error", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("c2", "e1"), "c2": ok(`<html>`)})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Futures.ListAll(ctx, 4, nil))
		var unexpected *UnexpectedResponseError
		if len(got.items) != 1 || len(got.errs) != 1 || !errors.As(got.errs[0], &unexpected) {
			t.Errorf("items = %d, errs = %v", len(got.items), got.errs)
		}
	})
	t.Run("a cancelled context is yielded as the context's error", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("c2", "e1"), "c2": futuresPage("", "e2")})
		c, _ := newTestClient(t, srv.URL)
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var items int
		var last error
		for _, err := range c.Futures.ListAll(cctx, 4, nil) {
			if err != nil {
				last = err
				continue
			}
			items++
			cancel()
		}
		if items != 1 || last != context.Canceled {
			t.Errorf("items = %d, err = %v, want 1 and context.Canceled", items, last)
		}
	})
	t.Run("breaking inside the first page makes no second request", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("c2", "e1", "e2", "e3"), "c2": futuresPage("", "e4")})
		c, _ := newTestClient(t, srv.URL)
		var ids []string
		for item, err := range c.Futures.ListAll(ctx, 4, nil) {
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, *item.EventID)
			if len(ids) == 2 {
				break
			}
		}
		if !reflect.DeepEqual(ids, []string{"e1", "e2"}) || len(srv.requests()) != 1 {
			t.Errorf("ids = %v, requests = %d", ids, len(srv.requests()))
		}
	})
	t.Run("breaking after the last item of a page stops before the next page", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": futuresPage("c2", "e1", "e2"), "c2": futuresPage("", "e3")})
		c, _ := newTestClient(t, srv.URL)
		count := 0
		for _, err := range c.Futures.ListAll(ctx, 4, nil) {
			if err != nil {
				t.Fatal(err)
			}
			count++
			if count == 2 {
				break
			}
		}
		if len(srv.requests()) != 1 {
			t.Errorf("%d requests, want 1", len(srv.requests()))
		}
	})
}

func promoIDs(items []*Promotion) []string {
	var ids []string
	for _, p := range items {
		ids = append(ids, *p.PromoID)
	}
	return ids
}

func TestPromotionsListAll(t *testing.T) {
	ctx := context.Background()
	t.Run("follows the top-level next_cursor", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{
			"":   promotionsPage("p2", "a", "b"),
			"p2": promotionsPage("p3", "c"),
			"p3": promotionsPage("", "d"),
		})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.Promotions.ListAll(ctx, nil))
		if len(got.errs) != 0 || !reflect.DeepEqual(promoIDs(got.items), []string{"a", "b", "c", "d"}) {
			t.Errorf("ids = %v, errs = %v", promoIDs(got.items), got.errs)
		}
		if want := []string{"<none>", "p2", "p3"}; !reflect.DeepEqual(srv.cursors(), want) {
			t.Errorf("cursors = %v, want %v", srv.cursors(), want)
		}
	})
	t.Run("starts from the cursor in params and keeps the other params", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"start": promotionsPage("p2", "a"), "p2": promotionsPage("", "b")})
		c, _ := newTestClient(t, srv.URL)
		params := &PromotionsListParams{Cursor: "start", AffiliateIDs: []int64{19, 23}, Limit: Int64(1)}
		got := collect(c.Promotions.ListAll(ctx, params))
		if len(got.items) != 2 || params.Cursor != "start" {
			t.Errorf("items = %d, params.Cursor = %q", len(got.items), params.Cursor)
		}
		for _, r := range srv.requests() {
			if !reflect.DeepEqual(r.values("affiliate_ids"), []string{"19,23"}) || !reflect.DeepEqual(r.values("limit"), []string{"1"}) {
				t.Errorf("params lost on a page: %v", r.Query)
			}
		}
	})
	t.Run("stops on null, absent and empty next_cursor", func(t *testing.T) {
		for _, tail := range []string{`,"next_cursor":null`, ``, `,"next_cursor":""`} {
			srv := newPagedServer(t, "cursor", map[string]*reply{"": ok(`{"promotions":[{"promo_id":"a"}]` + tail + `}`)})
			c, _ := newTestClient(t, srv.URL)
			got := collect(c.Promotions.ListAll(ctx, nil))
			if len(got.items) != 1 || len(srv.requests()) != 1 {
				t.Errorf("tail %q: items = %d, requests = %d", tail, len(got.items), len(srv.requests()))
			}
		}
	})
	t.Run("stops on a repeated cursor and on an empty page", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": promotionsPage("x", "a"), "x": promotionsPage("x", "b")})
		c, _ := newTestClient(t, srv.URL)
		if got := collect(c.Promotions.ListAll(ctx, nil)); len(got.items) != 2 || len(srv.requests()) != 2 {
			t.Errorf("repeat: items = %d, requests = %d", len(got.items), len(srv.requests()))
		}
		srv2 := newPagedServer(t, "cursor", map[string]*reply{"": promotionsPage("x", "a"), "x": promotionsPage("y")})
		c2, _ := newTestClient(t, srv2.URL)
		if got := collect(c2.Promotions.ListAll(ctx, nil)); len(got.items) != 1 || len(srv2.requests()) != 2 {
			t.Errorf("empty: items = %d, requests = %d", len(got.items), len(srv2.requests()))
		}
	})
	t.Run("an error on a later page and a break", func(t *testing.T) {
		srv := newPagedServer(t, "cursor", map[string]*reply{"": promotionsPage("p2", "a"), "p2": failure(403, `{"message":"no"}`)})
		c, _ := newTestClient(t, srv.URL, WithMaxRetries(0))
		got := collect(c.Promotions.ListAll(ctx, nil))
		if len(got.items) != 1 || len(got.errs) != 1 || !errors.Is(got.errs[0], ErrPermissionDenied) {
			t.Errorf("items = %d, errs = %v", len(got.items), got.errs)
		}
		srv2 := newPagedServer(t, "cursor", map[string]*reply{"": promotionsPage("p2", "a", "b"), "p2": promotionsPage("", "c")})
		c2, _ := newTestClient(t, srv2.URL)
		for range c2.Promotions.ListAll(ctx, nil) {
			break
		}
		if len(srv2.requests()) != 1 {
			t.Errorf("%d requests after a break, want 1", len(srv2.requests()))
		}
	})
}

func scheduleUUIDs(items []*ScheduledEvent) []string {
	var ids []string
	for _, e := range items {
		ids = append(ids, *e.EventUUID)
	}
	return ids
}

func TestV1ScheduleAll(t *testing.T) {
	ctx := context.Background()
	t.Run("pages by the last item's event_uuid, sent as last_event_uuid", func(t *testing.T) {
		srv := newPagedServer(t, "last_event_uuid", map[string]*reply{
			"":   schedulePage("u1", "u2"),
			"u2": schedulePage("u3", "u4"),
			"u4": schedulePage(),
		})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.V1.Sports.ScheduleAll(ctx, 4, nil))
		if len(got.errs) != 0 || !reflect.DeepEqual(scheduleUUIDs(got.items), []string{"u1", "u2", "u3", "u4"}) {
			t.Errorf("uuids = %v, errs = %v", scheduleUUIDs(got.items), got.errs)
		}
		if want := []string{"<none>", "u2", "u4"}; !reflect.DeepEqual(srv.cursors(), want) {
			t.Errorf("cursors = %v, want %v", srv.cursors(), want)
		}
		if srv.requests()[0].Path != "/api/v1/sports/4/schedule" {
			t.Errorf("path = %q", srv.requests()[0].Path)
		}
	})
	t.Run("starts from last_event_uuid in params and leaves the params alone", func(t *testing.T) {
		srv := newPagedServer(t, "last_event_uuid", map[string]*reply{"seed": schedulePage("u1"), "u1": schedulePage()})
		c, _ := newTestClient(t, srv.URL)
		params := &V1SportsScheduleParams{LastEventUUID: "seed", Limit: Int64(2), Include: []ScheduleInclude{}}
		before := *params
		got := collect(c.V1.Sports.ScheduleAll(ctx, 4, params))
		if len(got.items) != 1 {
			t.Errorf("items = %d", len(got.items))
		}
		if !reflect.DeepEqual(*params, before) {
			t.Errorf("params changed: %+v", *params)
		}
		if want := []string{"seed", "u1"}; !reflect.DeepEqual(srv.cursors(), want) {
			t.Errorf("cursors = %v, want %v", srv.cursors(), want)
		}
		for _, r := range srv.requests() {
			if !reflect.DeepEqual(r.values("limit"), []string{"2"}) {
				t.Errorf("limit not kept on every page: %v", r.Query)
			}
		}
	})
	t.Run("stops on a page with no schedules", func(t *testing.T) {
		srv := newPagedServer(t, "last_event_uuid", map[string]*reply{"": schedulePage()})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.V1.Sports.ScheduleAll(ctx, 4, nil))
		if len(got.items) != 0 || len(srv.requests()) != 1 {
			t.Errorf("items = %d, requests = %d", len(got.items), len(srv.requests()))
		}
	})
	t.Run("stops when the last item has no event_uuid", func(t *testing.T) {
		srv := newPagedServer(t, "last_event_uuid", map[string]*reply{"": ok(`{"schedules":[{"event_uuid":"u1"},{"event_id":"no-uuid"}]}`)})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.V1.Sports.ScheduleAll(ctx, 4, nil))
		if len(got.items) != 2 || len(srv.requests()) != 1 {
			t.Errorf("items = %d, requests = %d", len(got.items), len(srv.requests()))
		}
	})
	t.Run("stops when a page repeats the same last uuid", func(t *testing.T) {
		srv := newPagedServer(t, "last_event_uuid", map[string]*reply{"": schedulePage("u1"), "u1": schedulePage("u1")})
		c, _ := newTestClient(t, srv.URL)
		got := collect(c.V1.Sports.ScheduleAll(ctx, 4, nil))
		if len(got.items) != 2 || len(srv.requests()) != 2 {
			t.Errorf("items = %d, requests = %d, want 2 and 2", len(got.items), len(srv.requests()))
		}
	})
	t.Run("an error on a later page and a break", func(t *testing.T) {
		srv := newPagedServer(t, "last_event_uuid", map[string]*reply{"": schedulePage("u1"), "u1": failure(404, `{}`)})
		c, _ := newTestClient(t, srv.URL, WithMaxRetries(0))
		got := collect(c.V1.Sports.ScheduleAll(ctx, 4, nil))
		if len(got.items) != 1 || len(got.errs) != 1 || !errors.Is(got.errs[0], ErrNotFound) {
			t.Errorf("items = %d, errs = %v", len(got.items), got.errs)
		}
		srv2 := newPagedServer(t, "last_event_uuid", map[string]*reply{"": schedulePage("u1", "u2"), "u2": schedulePage("u3")})
		c2, _ := newTestClient(t, srv2.URL)
		for range c2.V1.Sports.ScheduleAll(ctx, 4, nil) {
			break
		}
		if len(srv2.requests()) != 1 {
			t.Errorf("%d requests after a break", len(srv2.requests()))
		}
	})
}

func TestPaginateDirect(t *testing.T) {
	type page struct {
		items []int
		next  string
	}
	// noFailure is a cursor no page uses, for runs where every fetch works.
	const noFailure = "\x00never"
	run := func(start string, pages map[string]page, failAt string) (items []int, errs []error, fetched []string) {
		seq := paginate(start,
			func(cursor string) (page, error) {
				fetched = append(fetched, cursor)
				if cursor == failAt {
					return page{}, errors.New("fetch failed")
				}
				return pages[cursor], nil
			},
			func(p page) []int { return p.items },
			func(p page) string { return p.next },
		)
		for item, err := range seq {
			if err != nil {
				errs = append(errs, err)
				if item != 0 {
					t.Errorf("item %d next to an error", item)
				}
				continue
			}
			items = append(items, item)
		}
		return
	}
	t.Run("walks the pages in order", func(t *testing.T) {
		items, errs, fetched := run("", map[string]page{"": {[]int{1, 2}, "b"}, "b": {[]int{3}, ""}}, noFailure)
		if !reflect.DeepEqual(items, []int{1, 2, 3}) || len(errs) != 0 || !reflect.DeepEqual(fetched, []string{"", "b"}) {
			t.Errorf("items = %v, errs = %v, fetched = %q", items, errs, fetched)
		}
	})
	t.Run("starts at the start cursor", func(t *testing.T) {
		_, _, fetched := run("s", map[string]page{"s": {[]int{1}, ""}}, noFailure)
		if !reflect.DeepEqual(fetched, []string{"s"}) {
			t.Errorf("fetched = %q", fetched)
		}
	})
	t.Run("an empty page ends the walk", func(t *testing.T) {
		items, _, fetched := run("", map[string]page{"": {nil, "b"}, "b": {[]int{1}, ""}}, noFailure)
		if len(items) != 0 || len(fetched) != 1 {
			t.Errorf("items = %v, fetched = %q", items, fetched)
		}
	})
	t.Run("a repeated cursor ends the walk", func(t *testing.T) {
		items, _, fetched := run("", map[string]page{"": {[]int{1}, "b"}, "b": {[]int{2}, "b"}}, noFailure)
		if !reflect.DeepEqual(items, []int{1, 2}) || len(fetched) != 2 {
			t.Errorf("items = %v, fetched = %q", items, fetched)
		}
	})
	t.Run("an error is yielded once with a zero item and ends the walk", func(t *testing.T) {
		items, errs, fetched := run("", map[string]page{"": {[]int{1}, "b"}, "b": {[]int{2}, ""}}, "b")
		if !reflect.DeepEqual(items, []int{1}) || len(errs) != 1 || len(fetched) != 2 {
			t.Errorf("items = %v, errs = %v, fetched = %q", items, errs, fetched)
		}
	})
	t.Run("an error on the first fetch", func(t *testing.T) {
		items, errs, _ := run("", nil, "")
		if len(items) != 0 || len(errs) != 1 {
			t.Errorf("items = %v, errs = %v", items, errs)
		}
	})
	t.Run("breaking stops the walk without another fetch", func(t *testing.T) {
		var fetched []string
		seq := paginate("",
			func(cursor string) (page, error) {
				fetched = append(fetched, cursor)
				return page{[]int{1, 2}, "next"}, nil
			},
			func(p page) []int { return p.items },
			func(p page) string { return p.next },
		)
		for range seq {
			break
		}
		if len(fetched) != 1 {
			t.Errorf("fetched = %q", fetched)
		}
	})
	t.Run("a loop that wants more than the walk gives is not called again after the end", func(t *testing.T) {
		calls := 0
		seq := paginate("",
			func(string) (page, error) { calls++; return page{[]int{1}, ""}, nil },
			func(p page) []int { return p.items },
			func(p page) string { return p.next },
		)
		for range seq {
		}
		if calls != 1 {
			t.Errorf("fetch ran %d times", calls)
		}
	})
}

func TestLastItem(t *testing.T) {
	type thing struct{ name string }
	a, b := &thing{"a"}, &thing{"b"}
	if got := lastItem[thing](nil); got != nil {
		t.Errorf("nil slice: %v", got)
	}
	if got := lastItem([]*thing{}); got != nil {
		t.Errorf("empty slice: %v", got)
	}
	if got := lastItem([]*thing{a}); got != a {
		t.Errorf("one item: %v", got)
	}
	if got := lastItem([]*thing{a, b}); got != b {
		t.Errorf("two items: %v", got)
	}
	if got := lastItem([]*thing{a, nil}); got != nil {
		t.Errorf("a nil last item: %v", got)
	}
	var empty []*ScheduledEvent
	if got := lastItem(empty).GetEventUUID(); got != "" {
		t.Errorf("accessor chain on an empty page = %q", got)
	}
}
