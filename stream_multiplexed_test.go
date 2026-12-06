package therundown

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// ---- helpers for the multiplexed stream tests ----

// openMux opens a multiplexed stream against a fresh local server and returns the server, the
// stream and the server's end of the first connection.
func openMux(t *testing.T, opts ...StreamOption) (*wsServer, *MultiplexedStream, *wsConn) {
	t.Helper()
	server := newWSServer(t)
	m, err := server.client().Stream.Multiplexed(context.Background(), opts...)
	if err != nil {
		t.Fatalf("Multiplexed: %v", err)
	}
	t.Cleanup(func() { m.Close() })
	return server, m, server.next()
}

// A subscribeOutcome is what Subscribe returned.
type subscribeOutcome struct {
	sub *Subscription
	err error
}

// subscribeAsync calls Subscribe in its own goroutine, because it blocks until the server
// answers.
func subscribeAsync(ctx context.Context, m *MultiplexedStream, channel Channel, params *SubscriptionParams) <-chan subscribeOutcome {
	out := make(chan subscribeOutcome, 1)
	go func() {
		sub, err := m.Subscribe(ctx, channel, params)
		out <- subscribeOutcome{sub, err}
	}()
	return out
}

// rawAction waits for the next frame the client sent and returns its text unchanged.
func rawAction(t *testing.T, c *wsConn) string {
	t.Helper()
	select {
	case text := <-c.received:
		return text
	case <-time.After(waitTime):
		t.Fatal("the client sent nothing")
		return ""
	}
}

// decodeAction decodes the text of an action the client sent.
func decodeAction(t *testing.T, text string) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("the client sent %q, which is not a JSON object", text)
	}
	return out
}

// sameJSON checks that a decoded JSON value equals the JSON text want.
func sameJSON(t *testing.T, what string, got any, want string) {
	t.Helper()
	var decoded any
	if err := json.Unmarshal([]byte(want), &decoded); err != nil {
		t.Fatalf("the test's own JSON %q is invalid: %v", want, err)
	}
	if !reflect.DeepEqual(got, decoded) {
		t.Errorf("%s = %v, want %s", what, got, want)
	}
}

// subscribeOK subscribes under id (or a made-up one when id is empty), plays the server's part
// and returns the subscription with the exact text of the subscribe action the client sent.
func subscribeOK(t *testing.T, m *MultiplexedStream, conn *wsConn, id string, channel Channel, params *SubscriptionParams) (*Subscription, string) {
	t.Helper()
	result := make(chan subscribeOutcome, 1)
	go func() {
		var sub *Subscription
		var err error
		if id == "" {
			sub, err = m.Subscribe(context.Background(), channel, params)
		} else {
			sub, err = m.SubscribeWithID(context.Background(), id, channel, params)
		}
		result <- subscribeOutcome{sub, err}
	}()
	text := rawAction(t, conn)
	action := decodeAction(t, text)
	if action["action"] != "subscribe" {
		t.Fatalf("the client sent %s, want a subscribe", text)
	}
	sent, _ := action["id"].(string)
	conn.send(fmt.Sprintf(`{"type":"subscribed","id":%q,"sequence":1}`, sent))
	out := receive(t, result, "Subscribe to return")
	if out.err != nil {
		t.Fatalf("Subscribe: %v", out.err)
	}
	return out.sub, text
}

// readMessages reads n messages from a stream.
func readMessages(t *testing.T, m *MultiplexedStream, n int) []StreamMessage {
	t.Helper()
	out := make([]StreamMessage, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, nextMessage(t, m))
	}
	return out
}

// waitFor polls until cond is true. It is for state that has no event to wait on.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTime)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// holdReconnect makes the second connection request of a server wait until release is called.
// It then answers it with status, or lets it connect when status is 0. entered receives a value
// when the held request has arrived, which means the stream is reconnecting.
func holdReconnect(t *testing.T, server *wsServer, status int) (entered chan struct{}, release func()) {
	t.Helper()
	entered = make(chan struct{}, 1)
	gate := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
		if n != 2 {
			return false
		}
		entered <- struct{}{}
		<-gate
		if status == 0 {
			return false
		}
		w.WriteHeader(status)
		return true
	})
	return entered, release
}

// deltaFrame builds a delta frame like the captured ones.
func deltaFrame(id string, subSequence int, messageType, data string) string {
	return fmt.Sprintf(`{"type":"delta","id":%q,"sequence":%d,"sub_sequence":%d,"data":{"meta":{"type":%q,"version":"v2","timestamp":1796580000},"data":%s}}`,
		id, subSequence+100, subSequence, messageType, data)
}

// priceDelta builds a market price delta.
func priceDelta(id string, subSequence int) string {
	return deltaFrame(id, subSequence, "market_price", `{"event_id":"e1","price":"-110"}`)
}

// playDelta builds a play delta for an event with the given play sequence.
func playDelta(id string, subSequence int, event string, sequence int) string {
	return deltaFrame(id, subSequence, "play", fmt.Sprintf(`{"event_id":%q,"sequence":%d,"play_id":%d}`, event, sequence, sequence+1000))
}

// closeInfoSink returns an option that collects OnStreamClose calls, and the channel they land
// in. The channel is large so the stream's goroutine never blocks on it.
func closeInfoSink() (StreamOption, chan StreamCloseInfo) {
	ch := make(chan StreamCloseInfo, 256)
	return OnStreamClose(func(info StreamCloseInfo) { ch <- info }), ch
}

// openSink returns an option that collects OnStreamOpen calls.
func openSink() (StreamOption, chan bool) {
	ch := make(chan bool, 64)
	return OnStreamOpen(func(reconnected bool) { ch <- reconnected }), ch
}

// ---- 1. the request ----

func TestMultiplexedRequest(t *testing.T) {
	cases := []struct {
		name  string
		opts  []StreamOption
		query string
	}{
		{"no query by default", nil, ""},
		{"usage every 30 seconds", []StreamOption{WithUsageInterval(30 * time.Second)}, "usage_frames=30"},
		{"usage off", []StreamOption{WithUsageInterval(0)}, "usage_frames=0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, m, _ := openMux(t, tc.opts...)
			defer m.Close()
			request := server.request(0)
			if request.URL.Path != "/api/v2/ws" {
				t.Errorf("path = %q", request.URL.Path)
			}
			if request.URL.RawQuery != tc.query {
				t.Errorf("query = %q, want %q", request.URL.RawQuery, tc.query)
			}
			if key := request.Header.Get("X-TheRundown-Key"); key != testKey {
				t.Errorf("key header = %q", key)
			}
			if state := m.State(); state != StreamOpen {
				t.Errorf("state = %q, want open", state)
			}
		})
	}
}

// ---- 2. Subscribe ----

func TestMultiplexedSubscribeSendsTheActionAndReturnsOnSubscribed(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()

	// nil params and empty params both send an empty params object.
	for i, params := range []*SubscriptionParams{nil, {}} {
		wantID := fmt.Sprintf("markets-%d", i+1)
		sub, text := subscribeOK(t, m, conn, "", ChannelMarkets, params)
		want := fmt.Sprintf(`{"action":"subscribe","id":%q,"channel":"markets","params":{}}`, wantID)
		if text != want {
			t.Errorf("the client sent %s\n want %s", text, want)
		}
		if sub.ID != wantID || sub.Channel != ChannelMarkets {
			t.Errorf("subscription = %+v", sub)
		}
		// The same frame also reaches the reader.
		subscribed, ok := nextMessage(t, m).(*SubscribedFrame)
		if !ok || subscribed.ID != wantID || subscribed.Sequence != 1 {
			t.Errorf("Next = %#v, want the subscribed frame of %s", subscribed, wantID)
		}
	}
}

func TestMultiplexedSubscribeBlocksUntilTheServerAnswers(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	result := subscribeAsync(context.Background(), m, ChannelMarkets, nil)
	rawAction(t, conn)
	select {
	case out := <-result:
		t.Fatalf("Subscribe returned before the server answered: %+v", out)
	case <-time.After(50 * time.Millisecond):
	}
	conn.send(`{"type":"subscribed","id":"markets-1","sequence":1}`)
	if out := receive(t, result, "Subscribe"); out.err != nil || out.sub == nil {
		t.Errorf("Subscribe = %+v", out)
	}
}

// ---- 3. the wire form of every parameter ----

func TestMultiplexedSubscriptionParamsWireForm(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	cases := []struct {
		name   string
		params *SubscriptionParams
		want   string
	}{
		{
			name: "every field",
			params: &SubscriptionParams{
				SportIDs:                      []int64{4, 2},
				EventIDs:                      []string{"a", "b"},
				MarketIDs:                     []int64{1, 2},
				AffiliateIDs:                  []int64{19, 23},
				MainLine:                      true,
				IncludeLive:                   Bool(false),
				ExcludeLiquidityOnly:          true,
				ExcludeAlternatesAffiliateIDs: []int64{19},
				Snapshot:                      true,
				Date:                          "2026-12-06",
				Offset:                        Int64(-300),
				ParticipantIDs:                []int64{5, 6},
				ParticipantType:               ParticipantTypeTeam,
				HideNoMarkets:                 true,
				EventStatus:                   []string{"STATUS_SCHEDULED", "STATUS_IN_PROGRESS"},
				ExcludeStatus:                 []string{"STATUS_FINAL"},
				Limit:                         Int64(50),
				BeforeSequence:                Int64(90),
				AfterSequence:                 Int64(10),
				ResumePlays:                   map[string]int64{"a": 3},
			},
			want: `{"sport_ids":[4,2],"event_ids":["a","b"],"market_ids":[1,2],"affiliate_ids":[19,23],"main_line":true,"include_live":false,"exclude_liquidity_only":true,"exclude_alternates_affiliate_ids":[19],"snapshot":true,"date":"2026-12-06","offset":"-300","participant_ids":[5,6],"participant_type":"TYPE_TEAM","hide_no_markets":true,"event_status":"STATUS_SCHEDULED,STATUS_IN_PROGRESS","exclude_status":"STATUS_FINAL","limit":50,"before_sequence":90,"after_sequence":10,"resume":{"plays":{"a":3}}}`,
		},
		{"lists are JSON arrays", &SubscriptionParams{SportIDs: []int64{4}, EventIDs: []string{"x"}, MarketIDs: []int64{1}, AffiliateIDs: []int64{19}, ParticipantIDs: []int64{7}, ExcludeAlternatesAffiliateIDs: []int64{3}},
			`{"sport_ids":[4],"event_ids":["x"],"market_ids":[1],"affiliate_ids":[19],"participant_ids":[7],"exclude_alternates_affiliate_ids":[3]}`},
		{"a negative offset is a string", &SubscriptionParams{Offset: Int64(-300)}, `{"offset":"-300"}`},
		{"a zero offset is still sent", &SubscriptionParams{Offset: Int64(0)}, `{"offset":"0"}`},
		{"a positive offset is a string", &SubscriptionParams{Offset: Int64(120)}, `{"offset":"120"}`},
		{"statuses are joined with commas", &SubscriptionParams{EventStatus: []string{"A", "B", "C"}, ExcludeStatus: []string{"D", "E"}}, `{"event_status":"A,B,C","exclude_status":"D,E"}`},
		{"one status is a plain string", &SubscriptionParams{EventStatus: []string{"A"}}, `{"event_status":"A"}`},
		{"no statuses are left out", &SubscriptionParams{EventStatus: []string{}, ExcludeStatus: []string{}}, `{}`},
		{"participant type is its string", &SubscriptionParams{ParticipantType: ParticipantTypePlayer}, `{"participant_type":"TYPE_PLAYER"}`},
		{"include_live false is sent", &SubscriptionParams{IncludeLive: Bool(false)}, `{"include_live":false}`},
		{"include_live true is sent", &SubscriptionParams{IncludeLive: Bool(true)}, `{"include_live":true}`},
		{"include_live unset is left out", &SubscriptionParams{IncludeLive: nil}, `{}`},
		{"false switches are left out", &SubscriptionParams{MainLine: false, ExcludeLiquidityOnly: false, Snapshot: false, HideNoMarkets: false}, `{}`},
		{"true switches are sent", &SubscriptionParams{MainLine: true, ExcludeLiquidityOnly: true, Snapshot: true, HideNoMarkets: true}, `{"main_line":true,"exclude_liquidity_only":true,"snapshot":true,"hide_no_markets":true}`},
		{"play sequences", &SubscriptionParams{Limit: Int64(50), BeforeSequence: Int64(9), AfterSequence: Int64(3)}, `{"limit":50,"before_sequence":9,"after_sequence":3}`},
		{"resume plays", &SubscriptionParams{ResumePlays: map[string]int64{"e1": 12, "e2": 0}}, `{"resume":{"plays":{"e1":12,"e2":0}}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, text := subscribeOK(t, m, conn, "", ChannelMarkets, tc.params)
			action := decodeAction(t, text)
			if action["action"] != "subscribe" || action["channel"] != "markets" {
				t.Errorf("action = %s", text)
			}
			sameJSON(t, "params", action["params"], tc.want)
		})
	}
}

// ---- 4. ids ----

func TestMultiplexedMadeUpIDsShareOneCounter(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	want := []string{"markets-1", "plays-2", "scores-3"}
	for i, channel := range []Channel{ChannelMarkets, ChannelPlays, ChannelScores} {
		sub, _ := subscribeOK(t, m, conn, "", channel, nil)
		if sub.ID != want[i] || sub.Channel != channel {
			t.Errorf("subscription %d = %+v, want id %s", i, sub, want[i])
		}
	}
	if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, want) {
		t.Errorf("SubscriptionIDs = %v, want %v", got, want)
	}
}

func TestMultiplexedMadeUpIDSkipsATakenID(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	named, _ := subscribeOK(t, m, conn, "markets-2", ChannelMarkets, nil)
	if named.ID != "markets-2" {
		t.Fatalf("named id = %q", named.ID)
	}
	first, _ := subscribeOK(t, m, conn, "", ChannelMarkets, nil)
	second, _ := subscribeOK(t, m, conn, "", ChannelMarkets, nil)
	if first.ID != "markets-1" || second.ID != "markets-3" {
		t.Errorf("made-up ids = %s, %s, want markets-1 and markets-3 (markets-2 is taken)", first.ID, second.ID)
	}
	// Ids are listed in the order the subscriptions were made.
	if got, want := m.SubscriptionIDs(), []string{"markets-2", "markets-1", "markets-3"}; !reflect.DeepEqual(got, want) {
		t.Errorf("SubscriptionIDs = %v, want %v", got, want)
	}
	first.Unsubscribe()
	if got, want := m.SubscriptionIDs(), []string{"markets-2", "markets-3"}; !reflect.DeepEqual(got, want) {
		t.Errorf("SubscriptionIDs after Unsubscribe = %v, want %v", got, want)
	}
}

func TestMultiplexedSubscribeWithID(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	sub, text := subscribeOK(t, m, conn, "mine", ChannelScores, &SubscriptionParams{Date: "2026-12-06"})
	if sub.ID != "mine" || sub.Channel != ChannelScores {
		t.Errorf("subscription = %+v", sub)
	}
	if want := `{"action":"subscribe","id":"mine","channel":"scores","params":{"date":"2026-12-06"}}`; text != want {
		t.Errorf("the client sent %s\n want %s", text, want)
	}

	t.Run("an empty id", func(t *testing.T) {
		_, err := m.SubscribeWithID(context.Background(), "", ChannelMarkets, nil)
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("err = %v, want ErrInvalidArgument", err)
		}
		conn.expectNothing()
	})
	t.Run("an id that exists", func(t *testing.T) {
		_, err := m.SubscribeWithID(context.Background(), "mine", ChannelMarkets, nil)
		var action *StreamActionError
		if !errors.As(err, &action) {
			t.Fatalf("err = %v (%T), want *StreamActionError", err, err)
		}
		if action.Code != "duplicate_id" || action.ID != "mine" {
			t.Errorf("error = %+v", action)
		}
		if want := `therundown: a subscription with id "mine" already exists`; err.Error() != want {
			t.Errorf("message = %q, want %q", err.Error(), want)
		}
		conn.expectNothing()
		if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"mine"}) {
			t.Errorf("SubscriptionIDs = %v", got)
		}
	})
	t.Run("an unknown channel", func(t *testing.T) {
		if _, err := m.Subscribe(context.Background(), Channel("nope"), nil); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("Subscribe: err = %v, want ErrInvalidArgument", err)
		}
		if _, err := m.SubscribeWithID(context.Background(), "other", Channel("nope"), nil); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("SubscribeWithID: err = %v, want ErrInvalidArgument", err)
		}
		conn.expectNothing()
		if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"mine"}) {
			t.Errorf("SubscriptionIDs = %v", got)
		}
	})
}

// ---- 5. refusal ----

func TestMultiplexedSubscribeRefusedByTheServer(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	result := subscribeAsync(context.Background(), m, ChannelMarkets, nil)
	rawAction(t, conn)
	conn.send(`{"type":"error","id":"markets-1","code":"forbidden","message":"plan lacks channel"}`)
	out := receive(t, result, "Subscribe")
	var action *StreamActionError
	if !errors.As(out.err, &action) {
		t.Fatalf("err = %v (%T), want *StreamActionError", out.err, out.err)
	}
	if action.ID != "markets-1" || action.Code != "forbidden" || action.Message != "plan lacks channel" {
		t.Errorf("error = %+v", action)
	}
	if out.err.Error() != "therundown: plan lacks channel" {
		t.Errorf("message = %q", out.err.Error())
	}
	if out.sub != nil {
		t.Errorf("a subscription was returned with the error")
	}
	if ids := m.SubscriptionIDs(); len(ids) != 0 {
		t.Errorf("SubscriptionIDs = %v, want none", ids)
	}
	// The reader still sees the error frame.
	errFrame, ok := nextMessage(t, m).(*StreamErrorFrame)
	if !ok || errFrame.ID != "markets-1" || errFrame.Code != "forbidden" || errFrame.Message != "plan lacks channel" {
		t.Errorf("Next = %#v", errFrame)
	}
}

func TestMultiplexedRefusalWithoutAMessageStillFailsTheSubscribe(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	result := subscribeAsync(context.Background(), m, ChannelMarkets, nil)
	rawAction(t, conn)
	conn.send(`{"type":"error","id":"markets-1","code":"subscription_limit"}`)
	out := receive(t, result, "Subscribe")
	var action *StreamActionError
	if !errors.As(out.err, &action) || action.Code != "subscription_limit" || action.Message == "" {
		t.Errorf("err = %v (%T)", out.err, out.err)
	}
}

func TestMultiplexedErrorFramesDoNotRemoveEstablishedSubscriptions(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	subscribeOK(t, m, conn, "", ChannelMarkets, nil)
	readMessages(t, m, 1)

	t.Run("an error for an established subscription", func(t *testing.T) {
		conn.send(`{"type":"error","id":"markets-1","code":"buffer_overflow","message":"too slow"}`)
		errFrame, ok := nextMessage(t, m).(*StreamErrorFrame)
		if !ok || errFrame.ID != "markets-1" || errFrame.Code != "buffer_overflow" {
			t.Fatalf("Next = %#v", errFrame)
		}
		if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"markets-1"}) {
			t.Errorf("SubscriptionIDs = %v, want markets-1 to stay", got)
		}
	})
	t.Run("an error with no id", func(t *testing.T) {
		conn.send(frame(t, "error_unknown_action"))
		errFrame, ok := nextMessage(t, m).(*StreamErrorFrame)
		if !ok || errFrame.ID != "" || errFrame.Code != "unknown_action" {
			t.Fatalf("Next = %#v", errFrame)
		}
		if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"markets-1"}) {
			t.Errorf("SubscriptionIDs = %v", got)
		}
	})
	t.Run("an error for an unknown id", func(t *testing.T) {
		conn.send(`{"type":"error","id":"ghost","code":"not_found","message":"no such subscription"}`)
		if errFrame, ok := nextMessage(t, m).(*StreamErrorFrame); !ok || errFrame.ID != "ghost" {
			t.Fatalf("Next = %#v", errFrame)
		}
		if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"markets-1"}) {
			t.Errorf("SubscriptionIDs = %v", got)
		}
	})
}

// ---- 6. no answer ----

func TestMultiplexedSubscribeTimesOut(t *testing.T) {
	_, m, conn := openMux(t, WithSubscribeTimeout(50*time.Millisecond))
	defer m.Close()
	result := subscribeAsync(context.Background(), m, ChannelMarkets, nil)
	if action := decodeAction(t, rawAction(t, conn)); action["action"] != "subscribe" {
		t.Fatalf("first action = %v", action)
	}
	out := receive(t, result, "Subscribe")
	var action *StreamActionError
	if !errors.As(out.err, &action) {
		t.Fatalf("err = %v (%T), want *StreamActionError", out.err, out.err)
	}
	if action.ID != "markets-1" || action.Code != "" || action.Message != "the server did not answer the subscribe within 50ms" {
		t.Errorf("error = %+v", action)
	}
	// The server may have taken the subscribe, so the client takes it back.
	if text := rawAction(t, conn); text != `{"action":"unsubscribe","id":"markets-1"}` {
		t.Errorf("the client sent %s, want an unsubscribe", text)
	}
	if ids := m.SubscriptionIDs(); len(ids) != 0 {
		t.Errorf("SubscriptionIDs = %v, want none", ids)
	}
}

func TestMultiplexedSubscribeEndsWithTheContext(t *testing.T) {
	cases := []struct {
		name   string
		ctx    func() (context.Context, func())
		cancel bool
		want   error
	}{
		{"cancelled", func() (context.Context, func()) { return context.WithCancel(context.Background()) }, true, context.Canceled},
		{"deadline", func() (context.Context, func()) {
			return context.WithTimeout(context.Background(), 50*time.Millisecond)
		}, false, context.DeadlineExceeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, m, conn := openMux(t)
			defer m.Close()
			ctx, cancel := tc.ctx()
			defer cancel()
			result := subscribeAsync(ctx, m, ChannelMarkets, nil)
			rawAction(t, conn)
			if tc.cancel {
				cancel()
			}
			out := receive(t, result, "Subscribe")
			if !errors.Is(out.err, tc.want) {
				t.Errorf("err = %v, want the context's own %v", out.err, tc.want)
			}
			var action *StreamActionError
			if errors.As(out.err, &action) {
				t.Errorf("err is a *StreamActionError, want the context's error")
			}
			if text := rawAction(t, conn); text != `{"action":"unsubscribe","id":"markets-1"}` {
				t.Errorf("the client sent %s, want an unsubscribe", text)
			}
			if ids := m.SubscriptionIDs(); len(ids) != 0 {
				t.Errorf("SubscriptionIDs = %v, want none", ids)
			}
		})
	}
}

// ---- 7. Unsubscribe ----

func TestMultiplexedUnsubscribe(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	subscribeOK(t, m, conn, "", ChannelMarkets, nil)
	subscribeOK(t, m, conn, "", ChannelScores, nil)

	m.Unsubscribe("markets-1")
	if text := rawAction(t, conn); text != `{"action":"unsubscribe","id":"markets-1"}` {
		t.Errorf("the client sent %s", text)
	}
	if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"scores-2"}) {
		t.Errorf("SubscriptionIDs = %v", got)
	}
	// An id that is not subscribed sends nothing, and neither does a second Unsubscribe.
	m.Unsubscribe("markets-1")
	m.Unsubscribe("never-existed")
	conn.expectNothing()
}

func TestMultiplexedSubscriptionUnsubscribe(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	sub, _ := subscribeOK(t, m, conn, "", ChannelPlays, nil)
	sub.Unsubscribe()
	if text := rawAction(t, conn); text != `{"action":"unsubscribe","id":"plays-1"}` {
		t.Errorf("the client sent %s", text)
	}
	if ids := m.SubscriptionIDs(); len(ids) != 0 {
		t.Errorf("SubscriptionIDs = %v", ids)
	}
}

func TestMultiplexedUnsubscribeCancelsAWaitingSubscribe(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	result := subscribeAsync(context.Background(), m, ChannelMarkets, nil)
	rawAction(t, conn)
	m.Unsubscribe("markets-1")
	out := receive(t, result, "Subscribe")
	var action *StreamActionError
	if !errors.As(out.err, &action) {
		t.Fatalf("err = %v (%T), want *StreamActionError", out.err, out.err)
	}
	if action.ID != "markets-1" || action.Message != "the subscription was cancelled" {
		t.Errorf("error = %+v", action)
	}
	if text := rawAction(t, conn); text != `{"action":"unsubscribe","id":"markets-1"}` {
		t.Errorf("the client sent %s", text)
	}
	if ids := m.SubscriptionIDs(); len(ids) != 0 {
		t.Errorf("SubscriptionIDs = %v", ids)
	}
	// A late answer from the server for the dropped subscription changes nothing.
	conn.send(`{"type":"subscribed","id":"markets-1","sequence":1}`)
	if _, ok := nextMessage(t, m).(*SubscribedFrame); !ok {
		t.Errorf("the late subscribed frame was not delivered")
	}
	if ids := m.SubscriptionIDs(); len(ids) != 0 {
		t.Errorf("SubscriptionIDs = %v after a late answer", ids)
	}
}

func TestMultiplexedServerUnsubscribedFrame(t *testing.T) {
	t.Run("removes an established subscription for good", func(t *testing.T) {
		server, m, conn1 := openMux(t, fastReconnect)
		defer m.Close()
		subscribeOK(t, m, conn1, "", ChannelMarkets, nil)
		subscribeOK(t, m, conn1, "", ChannelScores, nil)
		conn1.send(`{"type":"unsubscribed","id":"markets-1","message":"subscription removed"}`)
		messages := readMessages(t, m, 3)
		if frame, ok := messages[2].(*UnsubscribedFrame); !ok || frame.ID != "markets-1" {
			t.Fatalf("third message = %#v", messages[2])
		}
		if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"scores-2"}) {
			t.Errorf("SubscriptionIDs = %v", got)
		}
		// After a reconnect only the remaining subscription is made again.
		conn1.drop()
		conn2 := server.next()
		action := decodeAction(t, rawAction(t, conn2))
		if action["id"] != "scores-2" || action["action"] != "subscribe" {
			t.Errorf("the client sent %v", action)
		}
		conn2.expectNothing()
	})
	t.Run("fails a waiting subscribe with the server's note", func(t *testing.T) {
		_, m, conn := openMux(t)
		defer m.Close()
		result := subscribeAsync(context.Background(), m, ChannelPlays, nil)
		rawAction(t, conn)
		conn.send(`{"type":"unsubscribed","id":"plays-1","message":"subscription removed: initial snapshot failed"}`)
		out := receive(t, result, "Subscribe")
		var action *StreamActionError
		if !errors.As(out.err, &action) || action.ID != "plays-1" || action.Message != "subscription removed: initial snapshot failed" {
			t.Errorf("err = %v (%T)", out.err, out.err)
		}
		if ids := m.SubscriptionIDs(); len(ids) != 0 {
			t.Errorf("SubscriptionIDs = %v", ids)
		}
	})
}

// ---- 8. Snapshot, Resync, RequestUsage ----

func TestMultiplexedSnapshotAndResync(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	sub, _ := subscribeOK(t, m, conn, "", ChannelMarkets, nil)

	params := &SubscriptionParams{Snapshot: true, Date: "2026-12-06", Offset: Int64(-300), EventStatus: []string{"A", "B"}}
	wantParams := `{"snapshot":true,"date":"2026-12-06","offset":"-300","event_status":"A,B"}`

	calls := []struct {
		name   string
		action string
		call   func(params *SubscriptionParams) error
	}{
		{"MultiplexedStream.Snapshot", "snapshot", func(p *SubscriptionParams) error { return m.Snapshot("markets-1", p) }},
		{"MultiplexedStream.Resync", "resync", func(p *SubscriptionParams) error { return m.Resync("markets-1", p) }},
		{"Subscription.Snapshot", "snapshot", sub.Snapshot},
		{"Subscription.Resync", "resync", sub.Resync},
	}
	for _, tc := range calls {
		t.Run(tc.name+" without params", func(t *testing.T) {
			if err := tc.call(nil); err != nil {
				t.Fatal(err)
			}
			text := rawAction(t, conn)
			if want := fmt.Sprintf(`{"action":%q,"id":"markets-1"}`, tc.action); text != want {
				t.Errorf("the client sent %s\n want %s", text, want)
			}
			if _, has := decodeAction(t, text)["params"]; has {
				t.Errorf("a params key was sent for nil params")
			}
		})
		t.Run(tc.name+" with params", func(t *testing.T) {
			if err := tc.call(params); err != nil {
				t.Fatal(err)
			}
			action := decodeAction(t, rawAction(t, conn))
			if action["action"] != tc.action || action["id"] != "markets-1" {
				t.Errorf("action = %v", action)
			}
			sameJSON(t, "params", action["params"], wantParams)
		})
	}

	t.Run("an unknown id", func(t *testing.T) {
		for name, call := range map[string]func() error{
			"Snapshot": func() error { return m.Snapshot("ghost", nil) },
			"Resync":   func() error { return m.Resync("ghost", nil) },
		} {
			err := call()
			var action *StreamActionError
			if !errors.As(err, &action) {
				t.Fatalf("%s: err = %v (%T), want *StreamActionError", name, err, err)
			}
			if action.Code != "not_found" || action.ID != "ghost" {
				t.Errorf("%s: error = %+v", name, action)
			}
		}
		conn.expectNothing()
	})
}

func TestMultiplexedRequestUsage(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	if err := m.RequestUsage(); err != nil {
		t.Fatal(err)
	}
	if text := rawAction(t, conn); text != `{"action":"usage"}` {
		t.Errorf("the client sent %s", text)
	}
}

// ---- 9. reconnect ----

func TestMultiplexedReconnectSubscribesAgain(t *testing.T) {
	onOpen, opens := openSink()
	server, m, conn1 := openMux(t, fastReconnect, onOpen)
	defer m.Close()
	if reconnected := receive(t, opens, "the first open"); reconnected {
		t.Errorf("the first open reported reconnected")
	}
	_, first := subscribeOK(t, m, conn1, "", ChannelMarkets, &SubscriptionParams{SportIDs: []int64{4}, MainLine: true})
	_, second := subscribeOK(t, m, conn1, "", ChannelScores, &SubscriptionParams{Date: "2026-12-06", Offset: Int64(-300)})
	_, third := subscribeOK(t, m, conn1, "", ChannelFutures, nil)

	conn1.drop()
	conn2 := server.next()
	if reconnected := receive(t, opens, "the second open"); !reconnected {
		t.Errorf("the second open did not report reconnected")
	}
	for i, want := range []string{first, second, third} {
		if got := rawAction(t, conn2); got != want {
			t.Errorf("subscribe %d after the reconnect:\n got  %s\n want %s", i+1, got, want)
		}
	}
	// Each subscription is made again exactly once.
	conn2.expectNothing()
	if got, want := m.SubscriptionIDs(), []string{"markets-1", "scores-2", "futures-3"}; !reflect.DeepEqual(got, want) {
		t.Errorf("SubscriptionIDs = %v, want %v", got, want)
	}
}

// ---- 10. plays resume ----

func playsParams() *SubscriptionParams {
	return &SubscriptionParams{EventIDs: []string{"e1", "e2"}, Snapshot: true, Limit: Int64(50), AfterSequence: Int64(3)}
}

func TestMultiplexedPlaysResumeAfterAReconnect(t *testing.T) {
	server, m, conn1 := openMux(t, fastReconnect)
	defer m.Close()
	sub, first := subscribeOK(t, m, conn1, "", ChannelPlays, playsParams())
	sameJSON(t, "first params", decodeAction(t, first)["params"], `{"event_ids":["e1","e2"],"snapshot":true,"limit":50,"after_sequence":3}`)

	// A lower sequence arriving later (13 after 15) does not lower a position.
	for i, d := range []struct {
		event    string
		sequence int
	}{{"e1", 12}, {"e2", 7}, {"e1", 15}, {"e1", 13}} {
		conn1.send(playDelta(sub.ID, i+1, d.event, d.sequence))
	}
	readMessages(t, m, 5) // the subscribed frame and four deltas

	conn1.drop()
	conn2 := server.next()
	second := decodeAction(t, rawAction(t, conn2))
	if second["action"] != "subscribe" || second["id"] != "plays-1" || second["channel"] != "plays" {
		t.Errorf("action = %v", second)
	}
	// event_ids and limit stay; snapshot, before_sequence and after_sequence are gone.
	sameJSON(t, "resume params", second["params"], `{"event_ids":["e1","e2"],"limit":50,"resume":{"plays":{"e1":15,"e2":7}}}`)

	// The first subscribe is not changed for good: positions move on with the next reconnect.
	conn2.send(`{"type":"subscribed","id":"plays-1","sequence":1}`)
	conn2.send(playDelta(sub.ID, 1, "e1", 20))
	readMessages(t, m, 2)
	conn2.drop()
	conn3 := server.next()
	third := decodeAction(t, rawAction(t, conn3))
	sameJSON(t, "second resume params", third["params"], `{"event_ids":["e1","e2"],"limit":50,"resume":{"plays":{"e1":20,"e2":7}}}`)
	conn3.expectNothing()
}

func TestMultiplexedPlaysWithoutAPositionForEveryEventSubscribeAsBefore(t *testing.T) {
	server, m, conn1 := openMux(t, fastReconnect)
	defer m.Close()
	sub, first := subscribeOK(t, m, conn1, "", ChannelPlays, playsParams())
	// Only e1 has had a play.
	conn1.send(playDelta(sub.ID, 1, "e1", 12))
	readMessages(t, m, 2)
	conn1.drop()
	conn2 := server.next()
	if got := rawAction(t, conn2); got != first {
		t.Errorf("subscribe after the reconnect:\n got  %s\n want %s", got, first)
	}
	if _, has := decodeAction(t, first)["params"].(map[string]any)["resume"]; has {
		t.Errorf("the first subscribe has a resume")
	}
}

func TestMultiplexedResumeCompleteRaisesPositionsButNeverLowersThem(t *testing.T) {
	server, m, conn1 := openMux(t, fastReconnect)
	defer m.Close()
	sub, _ := subscribeOK(t, m, conn1, "", ChannelPlays, playsParams())
	conn1.send(playDelta(sub.ID, 1, "e1", 12))
	// e1 is lower than the position we hold, e2 had no position at all.
	conn1.send(`{"type":"resume_complete","id":"plays-1","sequence":9,"cursors":{"e1":5,"e2":9}}`)
	readMessages(t, m, 3)
	conn1.drop()
	conn2 := server.next()
	got := decodeAction(t, rawAction(t, conn2))
	sameJSON(t, "params", got["params"], `{"event_ids":["e1","e2"],"limit":50,"resume":{"plays":{"e1":12,"e2":9}}}`)

	// A higher cursor raises a position.
	conn2.send(`{"type":"subscribed","id":"plays-1","sequence":1}`)
	conn2.send(`{"type":"resume_complete","id":"plays-1","sequence":10,"cursors":{"e1":30}}`)
	readMessages(t, m, 2)
	conn2.drop()
	conn3 := server.next()
	got = decodeAction(t, rawAction(t, conn3))
	sameJSON(t, "params", got["params"], `{"event_ids":["e1","e2"],"limit":50,"resume":{"plays":{"e1":30,"e2":9}}}`)
}

func TestMultiplexedOnlyThePlaysChannelResumes(t *testing.T) {
	server, m, conn1 := openMux(t, fastReconnect)
	defer m.Close()
	live, liveFirst := subscribeOK(t, m, conn1, "", ChannelLive, &SubscriptionParams{EventIDs: []string{"e1"}, Snapshot: true})
	plays, playsFirst := subscribeOK(t, m, conn1, "", ChannelPlays, &SubscriptionParams{SportIDs: []int64{4}})
	conn1.send(playDelta(live.ID, 1, "e1", 12))
	conn1.send(playDelta(plays.ID, 1, "e1", 12))
	readMessages(t, m, 4)
	conn1.drop()
	conn2 := server.next()
	// The live subscription has the plays but is not on the plays channel. The plays
	// subscription has no event ids to resume.
	for i, want := range []string{liveFirst, playsFirst} {
		if got := rawAction(t, conn2); got != want {
			t.Errorf("subscribe %d after the reconnect:\n got  %s\n want %s", i+1, got, want)
		}
	}
	conn2.expectNothing()
}

// ---- 11. gaps ----

func TestMultiplexedGapDetection(t *testing.T) {
	cases := []struct {
		name string
		seqs []int
		want []StreamGap
	}{
		{"1, 2, 4 misses one", []int{1, 2, 4}, []StreamGap{{ID: "markets-1", Expected: 3, Received: 4}}},
		{"a gap is reported once", []int{1, 2, 4, 5, 6}, []StreamGap{{ID: "markets-1", Expected: 3, Received: 4}}},
		{"two gaps", []int{1, 3, 6}, []StreamGap{{ID: "markets-1", Expected: 2, Received: 3}, {ID: "markets-1", Expected: 4, Received: 6}}},
		{"a first delta may start anywhere", []int{7, 8, 9}, nil},
		{"no gap in a clean run", []int{1, 2, 3, 4}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gaps := make(chan StreamGap, 16)
			_, m, conn := openMux(t, OnStreamGap(func(g StreamGap) { gaps <- g }))
			defer m.Close()
			sub, _ := subscribeOK(t, m, conn, "", ChannelMarkets, nil)
			readMessages(t, m, 1)
			for _, n := range tc.seqs {
				conn.send(priceDelta(sub.ID, n))
				if _, ok := nextMessage(t, m).(*MarketPriceDelta); !ok {
					t.Fatalf("delta %d did not arrive as a MarketPriceDelta", n)
				}
			}
			// The callback ran before each delta was delivered, so every gap is in by now.
			var got []StreamGap
			for len(gaps) > 0 {
				got = append(got, <-gaps)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("gaps = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestMultiplexedGapCountRestartsAfterAReconnect(t *testing.T) {
	gaps := make(chan StreamGap, 16)
	server, m, conn1 := openMux(t, fastReconnect, OnStreamGap(func(g StreamGap) { gaps <- g }))
	defer m.Close()
	sub, _ := subscribeOK(t, m, conn1, "", ChannelMarkets, nil)
	readMessages(t, m, 1)
	for n := 1; n <= 5; n++ {
		conn1.send(priceDelta(sub.ID, n))
		nextMessage(t, m)
	}
	if len(gaps) != 0 {
		t.Fatalf("%d gaps before the reconnect", len(gaps))
	}
	conn1.drop()
	conn2 := server.next()
	rawAction(t, conn2)
	conn2.send(`{"type":"subscribed","id":"markets-1","sequence":1}`)
	// A new connection numbers its deltas from 1 again: that is not a gap.
	conn2.send(priceDelta(sub.ID, 1))
	conn2.send(priceDelta(sub.ID, 2))
	readMessages(t, m, 3)
	if len(gaps) != 0 {
		t.Errorf("a gap was reported for a restart at 1: %+v", <-gaps)
	}
	// The count is live again after the restart.
	conn2.send(priceDelta(sub.ID, 4))
	nextMessage(t, m)
	if got := <-gaps; got != (StreamGap{ID: "markets-1", Expected: 3, Received: 4}) {
		t.Errorf("gap = %+v", got)
	}
}

func TestMultiplexedResyncFromInsideTheGapCallback(t *testing.T) {
	var mux atomic.Pointer[MultiplexedStream]
	resyncErrors := make(chan error, 4)
	_, m, conn := openMux(t, OnStreamGap(func(g StreamGap) {
		resyncErrors <- mux.Load().Resync(g.ID, nil)
	}))
	defer m.Close()
	mux.Store(m)
	sub, _ := subscribeOK(t, m, conn, "", ChannelMarkets, nil)
	conn.send(priceDelta(sub.ID, 1))
	conn.send(priceDelta(sub.ID, 3))
	if err := receive(t, resyncErrors, "the resync from the callback"); err != nil {
		t.Errorf("Resync from the callback = %v", err)
	}
	if text := rawAction(t, conn); text != `{"action":"resync","id":"markets-1"}` {
		t.Errorf("the client sent %s, want a resync", text)
	}
	// The stream keeps delivering, so the callback did not deadlock it.
	readMessages(t, m, 3)
}

// ---- 12. LastDeltaID ----

func TestMultiplexedLastDeltaID(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	if got := m.LastDeltaID(); got != "" {
		t.Errorf("LastDeltaID at first = %q, want empty", got)
	}
	steps := []struct {
		name  string
		frame string
		want  string
	}{
		{"a snapshot_complete", `{"type":"snapshot_complete","id":"markets-1","sequence":3,"channel":"markets","delta_last_id":"100","message":"snapshot complete"}`, "100"},
		{"a frame without one", `{"type":"snapshot_complete","id":"markets-1","sequence":4,"channel":"markets"}`, "100"},
		{"a delta", `{"type":"delta","id":"markets-1","sequence":5,"sub_sequence":1,"delta_last_id":"250","data":{"meta":{"type":"market_price"},"data":{}}}`, "250"},
		{"a delta without one", priceDelta("markets-1", 2), "250"},
		{"an empty one", `{"type":"snapshot_complete","id":"markets-1","sequence":6,"delta_last_id":""}`, "250"},
		{"a snapshot", frame(t, "snapshot_events"), "8568710665"},
	}
	for _, step := range steps {
		conn.send(step.frame)
		// The position is updated before the frame is queued, so it is in once Next returns.
		nextMessage(t, m)
		if got := m.LastDeltaID(); got != step.want {
			t.Errorf("after %s: LastDeltaID = %q, want %q", step.name, got, step.want)
		}
	}
}

// ---- 13 and 14. while the stream reconnects ----

func TestMultiplexedSubscribeWhileReconnecting(t *testing.T) {
	sink, closes := closeInfoSink()
	server, m, conn1 := openMux(t, fastReconnect, sink)
	defer m.Close()
	// The second request is held, then refused with a 503. The third connects.
	entered, release := holdReconnect(t, server, http.StatusServiceUnavailable)
	conn1.drop()
	receive(t, closes, "the close callback")
	receive(t, entered, "the held connection request")
	if state := m.State(); state != StreamReconnecting {
		t.Fatalf("state = %q, want reconnecting", state)
	}

	result := subscribeAsync(context.Background(), m, ChannelMarkets, &SubscriptionParams{SportIDs: []int64{4}})
	waitFor(t, "the subscribe to be registered", func() bool { return len(m.SubscriptionIDs()) == 1 })
	release()

	conn2 := server.next()
	want := `{"action":"subscribe","id":"markets-1","channel":"markets","params":{"sport_ids":[4]}}`
	if got := rawAction(t, conn2); got != want {
		t.Errorf("the client sent %s\n want %s", got, want)
	}
	// It is sent once, not again by the reconnect logic.
	conn2.expectNothing()
	conn2.send(`{"type":"subscribed","id":"markets-1","sequence":1}`)
	out := receive(t, result, "Subscribe")
	if out.err != nil || out.sub == nil || out.sub.ID != "markets-1" {
		t.Errorf("Subscribe = %+v", out)
	}
	if n := server.requestCount(); n != 3 {
		t.Errorf("%d connection requests, want 3", n)
	}
}

func TestMultiplexedActionsWhileReconnecting(t *testing.T) {
	sink, closes := closeInfoSink()
	server, m, conn1 := openMux(t, fastReconnect, sink)
	defer m.Close()
	subscribeOK(t, m, conn1, "", ChannelMarkets, nil)
	subscribeOK(t, m, conn1, "", ChannelScores, nil)
	entered, release := holdReconnect(t, server, 0)
	conn1.drop()
	receive(t, closes, "the close callback")
	receive(t, entered, "the held connection request")

	var action *StreamActionError
	for name, err := range map[string]error{
		"Snapshot": m.Snapshot("markets-1", nil),
		"Resync":   m.Resync("markets-1", &SubscriptionParams{Snapshot: true}),
	} {
		if !errors.As(err, &action) || action.ID != "markets-1" || action.Message != "the stream is not connected" {
			t.Errorf("%s: err = %v (%T)", name, err, err)
		}
		if err != nil && err.Error() != "therundown: the stream is not connected" {
			t.Errorf("%s: message = %q", name, err.Error())
		}
	}
	err := m.RequestUsage()
	if !errors.As(err, &action) || action.ID != "" || action.Message != "the stream is not connected" {
		t.Errorf("RequestUsage: err = %v (%T)", err, err)
	}
	// An unknown id is still reported as such.
	if err := m.Snapshot("ghost", nil); !errors.As(err, &action) || action.Code != "not_found" {
		t.Errorf("Snapshot of an unknown id: err = %v", err)
	}

	// Unsubscribe works offline: it only forgets, so the next connection does not subscribe.
	m.Unsubscribe("scores-2")
	release()
	conn2 := server.next()
	got := decodeAction(t, rawAction(t, conn2))
	if got["id"] != "markets-1" {
		t.Errorf("the client sent %v", got)
	}
	conn2.expectNothing()
}

// ---- 15. endings ----

func TestMultiplexedCloseWhileSubscribeWaits(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	if state := m.State(); state != StreamOpen {
		t.Errorf("state = %q, want open", state)
	}
	result := subscribeAsync(context.Background(), m, ChannelMarkets, nil)
	rawAction(t, conn)
	if err := m.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	out := receive(t, result, "Subscribe")
	var action *StreamActionError
	if !errors.As(out.err, &action) {
		t.Fatalf("err = %v (%T), want *StreamActionError", out.err, out.err)
	}
	if action.ID != "markets-1" || action.Message != "the stream was closed" {
		t.Errorf("error = %+v", action)
	}
	if status := conn.closeStatus(); status != websocket.StatusNormalClosure {
		t.Errorf("the server saw close code %d, want 1000", status)
	}
	if state := m.State(); state != StreamClosed {
		t.Errorf("state = %q, want closed", state)
	}
	if _, err := m.Subscribe(context.Background(), ChannelMarkets, nil); !errors.Is(err, ErrStreamClosed) {
		t.Errorf("Subscribe after Close = %v, want ErrStreamClosed", err)
	}
	if _, err := m.SubscribeWithID(context.Background(), "x", ChannelMarkets, nil); !errors.Is(err, ErrStreamClosed) {
		t.Errorf("SubscribeWithID after Close = %v, want ErrStreamClosed", err)
	}
	if _, err := m.Next(context.Background()); !errors.Is(err, ErrStreamClosed) {
		t.Errorf("Next after Close = %v, want ErrStreamClosed", err)
	}
	if ids := m.SubscriptionIDs(); len(ids) != 0 {
		t.Errorf("SubscriptionIDs after Close = %v", ids)
	}
	waitFinished(t, m.stream)
}

func TestMultiplexedStreamEndsWhileSubscribeWaits(t *testing.T) {
	_, m, conn := openMux(t, fastReconnect)
	defer m.Close()
	result := subscribeAsync(context.Background(), m, ChannelMarkets, nil)
	rawAction(t, conn)
	conn.close(websocket.StatusPolicyViolation, "quota_exceeded:do_not_reconnect_until_reset")
	out := receive(t, result, "Subscribe")
	var closed *StreamClosedError
	if !errors.As(out.err, &closed) {
		t.Fatalf("err = %v (%T), want *StreamClosedError", out.err, out.err)
	}
	if closed.Code != 1008 || closed.Reason != "quota_exceeded:do_not_reconnect_until_reset" {
		t.Errorf("error = %+v", closed)
	}
	// The reader gets the very same error, and so does a later Subscribe.
	if err, _ := nextError(t, m); err != out.err {
		t.Errorf("Next ended with %v, want the error Subscribe returned", err)
	}
	if _, err := m.Subscribe(context.Background(), ChannelMarkets, nil); err != out.err {
		t.Errorf("Subscribe after the end = %v, want the same error", err)
	}
	if state := m.State(); state != StreamClosed {
		t.Errorf("state = %q, want closed", state)
	}
}

// ---- 16. a full typed flow from captured frames ----

func TestMultiplexedTypedFlowFromCapturedFrames(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	names := []string{
		"subscribed", "snapshot_events", "snapshot_plays_1", "snapshot_futures", "snapshot_complete",
		"delta_market_price_main_line", "delta_score_with_transition", "delta_play_football", "delta_game_stats",
		"resync_ack", "resume_complete", "snapshot_error", "usage", "error_unknown_action",
	}
	for _, name := range names {
		conn.send(frame(t, name))
	}
	messages := readMessages(t, m, len(names))

	for i, name := range names {
		if got := string(messages[i].Raw()); got != frame(t, name) {
			t.Errorf("%s: Raw does not return the frame as sent", name)
		}
	}
	if f, ok := messages[0].(*SubscribedFrame); !ok || f.ID != "plays-1" || f.Message != "subscribed to plays" || f.Sequence != 1 {
		t.Errorf("subscribed = %#v", messages[0])
	}
	if f, ok := messages[1].(*EventsSnapshotFrame); !ok || f.ID != "scores-1" || f.Channel != ChannelScores || f.DeltaLastID != "8568710665" || len(f.Data.GetEvents()) != 2 || f.Sequence != 8 || f.Scope["date"] != "2026-12-06" {
		t.Errorf("snapshot events = %#v", messages[1])
	} else if f.Data.GetEvents()[0].GetEventID() != "cb4897fb4aa56f220358d1af214f1fec" {
		t.Errorf("first snapshot event = %q", f.Data.GetEvents()[0].GetEventID())
	}
	if f, ok := messages[2].(*PlaysSnapshotFrame); !ok || f.ID != "plays-1" || f.Channel != ChannelPlays || f.Data.GetEventID() != "cb4897fb4aa56f220358d1af214f1fec" || len(f.Data.GetPlays()) != 4 {
		t.Errorf("snapshot plays = %#v", messages[2])
	} else if f.Cursor == nil || *f.Cursor != (PlaysSnapshotCursor{Count: 5, OldestSequence: 937, NewestSequence: 941}) {
		t.Errorf("plays cursor = %+v", f.Cursor)
	}
	if f, ok := messages[3].(*FuturesSnapshotFrame); !ok || f.ID != "futures-1" || f.Channel != ChannelFutures || len(f.Data.GetEvents()) != 2 || f.Data.GetEvents()[0].GetEventID() != "c2350a6f0a576fe0eb0bc905738ebbc9" {
		t.Errorf("snapshot futures = %#v", messages[3])
	}
	if f, ok := messages[4].(*SnapshotCompleteFrame); !ok || f.ID != "plays-1" || f.Channel != ChannelPlays || f.DeltaLastID != "8568710041" || f.Message != "snapshot complete" || f.Sequence != 3 {
		t.Errorf("snapshot complete = %#v", messages[4])
	}
	if f, ok := messages[5].(*MarketPriceDelta); !ok || f.ID != "markets-nfl" || f.SubSequence != 1 || f.Sequence != 4 || f.DeltaLastID != "8569554933" ||
		f.Meta != (StreamMeta{Type: "market_price", Version: "v2", Timestamp: 1796579775}) || f.Data.GetPrice() != "+300" || f.Data.GetEventID() != "a98eb4957ee1709e9edc53edda0540cf" {
		t.Errorf("market price delta = %#v", messages[5])
	}
	if f, ok := messages[6].(*ScoreDelta); !ok || f.ID != "live-nfl" || f.SubSequence != 149 || f.Meta.Type != "score" || f.Data.GetEventStatus() != "STATUS_IN_PROGRESS" || f.Data.GetEventID() != "a98eb4957ee1709e9edc53edda0540cf" {
		t.Errorf("score delta = %#v", messages[6])
	} else if f.Data.Transition == nil {
		t.Errorf("the score delta lost its transition")
	}
	if f, ok := messages[7].(*PlayDelta); !ok || f.ID != "live-nfl" || f.SubSequence != 8 || f.Meta.Type != "play" || f.Data.GetSequence() != 2 || f.Data.GetEventID() != "4085771b5f3b7ada0609054fc017a3c3" {
		t.Errorf("play delta = %#v", messages[7])
	}
	if f, ok := messages[8].(*GameStatsDelta); !ok || f.ID != "stats-nfl" || f.SubSequence != 17 || f.Meta.Type != "game_stats" || f.Data.GetEventID() != "196dbdff95bc0c8df21d3cfb8c4f5ce8" || f.Data.GetSportID() != 2 || f.Data.GetComplete() {
		t.Errorf("game stats delta = %#v", messages[8])
	}
	if f, ok := messages[9].(*ResyncAckFrame); !ok || f.ID != "scores-1" || f.Sequence != 29 || f.Message == "" {
		t.Errorf("resync ack = %#v", messages[9])
	}
	if f, ok := messages[10].(*ResumeCompleteFrame); !ok || f.ID != "plays-2" || f.Sequence != 39 || f.Cursors["cb4897fb4aa56f220358d1af214f1fec"] != 941 {
		t.Errorf("resume complete = %#v", messages[10])
	}
	if f, ok := messages[11].(*SnapshotErrorFrame); !ok || f.ID != "plays-3" || f.Code != "missing_snapshot_params" || f.Sequence != 46 || f.Message == "" {
		t.Errorf("snapshot error = %#v", messages[11])
	}
	if f, ok := messages[12].(*UsageMessage); !ok || f.Data.GetUsed() != 12500 || f.Data.GetRemaining() != 987500 || f.Data.GetLimit() != 1000000 || f.Data.GetPeriod() != "monthly" || f.Data.GetConnectionDatapoints() != 25 || f.Meta.Type != "usage" {
		t.Errorf("usage = %#v", messages[12])
	}
	if f, ok := messages[13].(*StreamErrorFrame); !ok || f.ID != "" || f.Code != "unknown_action" || f.Message != "unknown action: bogus" {
		t.Errorf("error = %#v", messages[13])
	}
	// The deltas moved the delta position along, and the last frame to carry one set it.
	if got := m.LastDeltaID(); got != "8570724505" {
		t.Errorf("LastDeltaID = %q, want the one of the game stats delta", got)
	}
}

// ---- 17. concurrency ----

func TestMultiplexedConcurrentUse(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()

	// The server answers every subscribe, follows it with a few deltas and confirms every
	// unsubscribe. It writes with the connection directly because it runs off the test goroutine.
	stopServer := make(chan struct{})
	serverDone := make(chan struct{})
	write := func(text string) {
		ctx, cancel := context.WithTimeout(context.Background(), waitTime)
		defer cancel()
		conn.conn.Write(ctx, websocket.MessageText, []byte(text))
	}
	go func() {
		defer close(serverDone)
		for {
			select {
			case <-stopServer:
				return
			case text := <-conn.received:
				var action struct {
					Action string `json:"action"`
					ID     string `json:"id"`
				}
				if json.Unmarshal([]byte(text), &action) != nil {
					continue
				}
				switch action.Action {
				case "subscribe":
					write(fmt.Sprintf(`{"type":"subscribed","id":%q,"sequence":1}`, action.ID))
					for n := 1; n <= 3; n++ {
						write(priceDelta(action.ID, n))
					}
				case "unsubscribe":
					write(fmt.Sprintf(`{"type":"unsubscribed","id":%q,"message":"subscription removed"}`, action.ID))
				}
			}
		}
	}()

	readerDone := make(chan error, 1)
	go func() {
		for {
			if _, err := m.Next(context.Background()); err != nil {
				readerDone <- err
				return
			}
		}
	}()

	var workers sync.WaitGroup
	for w := 0; w < 8; w++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := 0; i < 10; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), waitTime)
				sub, err := m.Subscribe(ctx, ChannelMarkets, &SubscriptionParams{SportIDs: []int64{4}})
				cancel()
				if err != nil {
					t.Errorf("Subscribe: %v", err)
					return
				}
				m.Snapshot(sub.ID, nil)
				m.Resync(sub.ID, nil)
				m.RequestUsage()
				m.LastDeltaID()
				m.SubscriptionIDs()
				m.Unsubscribe("nobody")
				if i%2 == 0 {
					sub.Unsubscribe()
				} else {
					m.Unsubscribe(sub.ID)
				}
			}
		}()
	}
	workersDone := make(chan struct{})
	go func() { workers.Wait(); close(workersDone) }()
	receive(t, workersDone, "the workers")

	// Close lands while more subscribes are in flight.
	var late sync.WaitGroup
	for w := 0; w < 4; w++ {
		late.Add(1)
		go func() {
			defer late.Done()
			for {
				ctx, cancel := context.WithTimeout(context.Background(), waitTime)
				_, err := m.Subscribe(ctx, ChannelScores, nil)
				cancel()
				if err != nil {
					return
				}
			}
		}()
	}
	closed := make(chan struct{})
	go func() { m.Close(); close(closed) }()
	receive(t, closed, "Close")
	lateDone := make(chan struct{})
	go func() { late.Wait(); close(lateDone) }()
	receive(t, lateDone, "the late subscribers")
	if err := receive(t, readerDone, "the reader"); !errors.Is(err, ErrStreamClosed) {
		t.Errorf("the reader ended with %v, want ErrStreamClosed", err)
	}
	close(stopServer)
	receive(t, serverDone, "the server goroutine")
}
