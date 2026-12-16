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

func TestMultiplexedRequest(t *testing.T) {
	cases := []struct {
		name  string
		opts  []StreamOption
		query string
	}{
		{"no query by default", nil, ""},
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

func TestMultiplexedRefusedByTheAPI(t *testing.T) {
	server := newWSServer(t)
	server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
		w.WriteHeader(401)
		return true
	})
	if m, err := server.client().Stream.Multiplexed(context.Background()); m != nil || !errors.Is(err, ErrAuthentication) {
		t.Errorf("Multiplexed = %v, %v, want only ErrAuthentication", m, err)
	}
}

func TestMultiplexedSubscribeSendsTheActionAndReturnsOnSubscribed(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()

	for i, channel := range []Channel{"markets", "scores", "plays", "stats", "live", "futures"} {
		// nil params and empty params both send an empty params object.
		var params *SubscriptionParams
		if i > 0 {
			params = &SubscriptionParams{}
		}
		wantID := fmt.Sprintf("%s-%d", channel, i+1)
		sub, text := subscribeOK(t, m, conn, "", channel, params)
		want := fmt.Sprintf(`{"action":"subscribe","id":%q,"channel":%q,"params":{}}`, wantID, channel)
		if text != want {
			t.Errorf("the client sent %s\n want %s", text, want)
		}
		if sub.ID != wantID || sub.Channel != channel {
			t.Errorf("subscription = %+v", sub)
		}
		// The same frame also reaches the reader.
		subscribed, ok := nextMessage(t, m).(*SubscribedFrame)
		if !ok || subscribed.ID != wantID || subscribed.Sequence != 1 {
			t.Errorf("Next = %#v, want the subscribed frame of %s", subscribed, wantID)
		}
	}
}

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
				ExcludeStatus:                 []string{"STATUS_FINAL", "STATUS_CANCELED"},
				Limit:                         Int64(50),
				BeforeSequence:                Int64(90),
				AfterSequence:                 Int64(10),
				ResumePlays:                   map[string]int64{"a": 3},
			},
			want: `{"sport_ids":[4,2],"event_ids":["a","b"],"market_ids":[1,2],"affiliate_ids":[19,23],"main_line":true,"include_live":false,"exclude_liquidity_only":true,"exclude_alternates_affiliate_ids":[19],"snapshot":true,"date":"2026-12-06","offset":"-300","participant_ids":[5,6],"participant_type":"TYPE_TEAM","hide_no_markets":true,"event_status":"STATUS_SCHEDULED,STATUS_IN_PROGRESS","exclude_status":"STATUS_FINAL,STATUS_CANCELED","limit":50,"before_sequence":90,"after_sequence":10,"resume":{"plays":{"a":3}}}`,
		},
		{"a zero offset is sent and empty lists are not", &SubscriptionParams{Offset: Int64(0), SportIDs: []int64{}, EventStatus: []string{}, ExcludeStatus: []string{}}, `{"offset":"0"}`},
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

func TestMultiplexedMadeUpIDs(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	subscribeOK(t, m, conn, "scores-2", ChannelScores, nil)
	first, _ := subscribeOK(t, m, conn, "", ChannelMarkets, nil)
	second, _ := subscribeOK(t, m, conn, "", ChannelScores, nil)
	// The channels share one counter, and a taken id is skipped.
	if first.ID != "markets-1" || second.ID != "scores-3" || second.Channel != ChannelScores {
		t.Errorf("made-up ids = %s, %s, want markets-1 and scores-3 (scores-2 is taken)", first.ID, second.ID)
	}
	// Ids are listed in the order the subscriptions were made.
	if got, want := m.SubscriptionIDs(), []string{"scores-2", "markets-1", "scores-3"}; !reflect.DeepEqual(got, want) {
		t.Errorf("SubscriptionIDs = %v, want %v", got, want)
	}
	first.Unsubscribe()
	if got, want := m.SubscriptionIDs(), []string{"scores-2", "scores-3"}; !reflect.DeepEqual(got, want) {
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
			t.Errorf("err = %v, want ErrInvalidArgument", err)
		}
		conn.expectNothing()
		if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"mine"}) {
			t.Errorf("SubscriptionIDs = %v", got)
		}
	})
}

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

	// A refusal without a message fails the subscribe too.
	result = subscribeAsync(context.Background(), m, ChannelMarkets, nil)
	rawAction(t, conn)
	conn.send(`{"type":"error","id":"markets-2","code":"subscription_limit"}`)
	out = receive(t, result, "Subscribe")
	if !errors.As(out.err, &action) || action.Code != "subscription_limit" || action.Message != "the subscription was refused" {
		t.Errorf("err = %v (%T)", out.err, out.err)
	}
}

func TestMultiplexedErrorFramesDoNotRemoveEstablishedSubscriptions(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	subscribeOK(t, m, conn, "", ChannelMarkets, nil)
	readMessages(t, m, 1)
	// An error for the subscription itself, and one for no subscription.
	for _, id := range []string{"markets-1", "ghost"} {
		conn.send(fmt.Sprintf(`{"type":"error","id":%q,"code":"buffer_overflow","message":"too slow"}`, id))
		if errFrame, ok := nextMessage(t, m).(*StreamErrorFrame); !ok || errFrame.ID != id {
			t.Fatalf("Next = %#v", errFrame)
		}
		if got := m.SubscriptionIDs(); !reflect.DeepEqual(got, []string{"markets-1"}) {
			t.Errorf("SubscriptionIDs = %v, want markets-1 to stay", got)
		}
	}
}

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
	_, m, conn := openMux(t)
	defer m.Close()
	ctx, cancel := context.WithCancel(context.Background())
	result := subscribeAsync(ctx, m, ChannelMarkets, nil)
	rawAction(t, conn)
	cancel()
	if out := receive(t, result, "Subscribe"); out.err != context.Canceled {
		t.Errorf("err = %v, want the context's own error", out.err)
	}
	if text := rawAction(t, conn); text != `{"action":"unsubscribe","id":"markets-1"}` {
		t.Errorf("the client sent %s, want an unsubscribe", text)
	}
	// A context that is already done sends nothing.
	if _, err := m.Subscribe(ctx, ChannelMarkets, nil); err != context.Canceled {
		t.Errorf("err = %v, want the context's own error", err)
	}
	conn.expectNothing()
	if ids := m.SubscriptionIDs(); len(ids) != 0 {
		t.Errorf("SubscriptionIDs = %v, want none", ids)
	}
}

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
	// Late frames for the dropped subscription are delivered and change nothing.
	late := []string{
		`{"type":"subscribed","id":"markets-1"}`,
		`{"type":"resume_complete","id":"markets-1","cursors":{"e1":1}}`,
		`{"type":"error","id":"markets-1"}`,
		`{"type":"unsubscribed","id":"markets-1"}`,
		priceDelta("markets-1", 1),
	}
	for _, text := range late {
		conn.send(text)
	}
	for i, message := range readMessages(t, m, len(late)) {
		if string(message.Raw()) != late[i] {
			t.Errorf("late message %d = %#v", i+1, message)
		}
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

func TestMultiplexedSnapshotAndResync(t *testing.T) {
	_, m, conn := openMux(t)
	defer m.Close()
	sub, _ := subscribeOK(t, m, conn, "", ChannelMarkets, nil)
	params := &SubscriptionParams{Snapshot: true, Date: "2026-12-06", Offset: Int64(-300), EventStatus: []string{"A", "B"}}
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"MultiplexedStream.Snapshot", m.Snapshot("markets-1", nil), `{"action":"snapshot","id":"markets-1"}`},
		{"MultiplexedStream.Resync", m.Resync("markets-1", params), `{"action":"resync","id":"markets-1","params":{"snapshot":true,"date":"2026-12-06","offset":"-300","event_status":"A,B"}}`},
		{"Subscription.Snapshot", sub.Snapshot(params), `{"action":"snapshot","id":"markets-1","params":{"snapshot":true,"date":"2026-12-06","offset":"-300","event_status":"A,B"}}`},
		{"Subscription.Resync", sub.Resync(nil), `{"action":"resync","id":"markets-1"}`},
	} {
		if tc.err != nil {
			t.Errorf("%s: err = %v", tc.name, tc.err)
		}
		sameJSON(t, tc.name, any(conn.expect()), tc.want)
	}
	var action *StreamActionError
	if err := m.Snapshot("ghost", nil); !errors.As(err, &action) || action.Code != "not_found" || action.ID != "ghost" {
		t.Errorf("an unknown id: err = %v (%T)", err, err)
	}
	conn.expectNothing()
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

func playsParams() *SubscriptionParams {
	return &SubscriptionParams{EventIDs: []string{"e1", "e2"}, Snapshot: true, Limit: Int64(50), BeforeSequence: Int64(90), AfterSequence: Int64(3)}
}

func TestMultiplexedPlaysResumeAfterAReconnect(t *testing.T) {
	server, m, conn1 := openMux(t, fastReconnect)
	defer m.Close()
	sub, first := subscribeOK(t, m, conn1, "", ChannelPlays, playsParams())
	sameJSON(t, "first params", decodeAction(t, first)["params"], `{"event_ids":["e1","e2"],"snapshot":true,"limit":50,"before_sequence":90,"after_sequence":3}`)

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
}

func TestMultiplexedPlaysForTooManyEventsSubscribeAsBefore(t *testing.T) {
	// The server takes at most 256 events in a resume.
	for _, events := range []int{256, 257} {
		server, m, conn1 := openMux(t, fastReconnect)
		params, cursors := &SubscriptionParams{}, map[string]any{}
		for i := range events {
			event := fmt.Sprintf("e%d", i)
			params.EventIDs = append(params.EventIDs, event)
			cursors[event] = 7.0
		}
		sub, first := subscribeOK(t, m, conn1, "", ChannelPlays, params)
		positions, _ := json.Marshal(cursors)
		conn1.send(fmt.Sprintf(`{"type":"resume_complete","id":%q,"cursors":%s}`, sub.ID, positions))
		readMessages(t, m, 2)
		conn1.drop()
		want := decodeAction(t, first)
		if events == 256 {
			want["params"].(map[string]any)["resume"] = map[string]any{"plays": cursors}
		}
		if got := server.next().expect(); !reflect.DeepEqual(got, want) {
			t.Errorf("%d events: subscribe after the reconnect:\n got  %.200v\n want %.200v", events, got, want)
		}
	}
}

func TestMultiplexedResumeCompleteRaisesPositionsButNeverLowersThem(t *testing.T) {
	server, m, conn1 := openMux(t, fastReconnect)
	defer m.Close()
	sub, _ := subscribeOK(t, m, conn1, "", ChannelPlays, &SubscriptionParams{EventIDs: []string{"e1"}})
	conn1.send(playDelta(sub.ID, 1, "e1", 12))
	// Lower than the position we hold.
	conn1.send(`{"type":"resume_complete","id":"plays-1","sequence":9,"cursors":{"e1":5}}`)
	readMessages(t, m, 3)
	conn1.drop()
	conn2 := server.next()
	got := decodeAction(t, rawAction(t, conn2))
	sameJSON(t, "params", got["params"], `{"event_ids":["e1"],"resume":{"plays":{"e1":12}}}`)

	// A higher cursor raises a position.
	conn2.send(`{"type":"subscribed","id":"plays-1","sequence":1}`)
	conn2.send(`{"type":"resume_complete","id":"plays-1","sequence":10,"cursors":{"e1":30}}`)
	readMessages(t, m, 2)
	conn2.drop()
	conn3 := server.next()
	got = decodeAction(t, rawAction(t, conn3))
	sameJSON(t, "params", got["params"], `{"event_ids":["e1"],"resume":{"plays":{"e1":30}}}`)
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

func TestMultiplexedGapDetection(t *testing.T) {
	gaps := make(chan StreamGap, 16)
	_, m, conn := openMux(t, OnStreamGap(func(g StreamGap) { gaps <- g }))
	defer m.Close()
	subscribeOK(t, m, conn, "a", ChannelMarkets, nil)
	subscribeOK(t, m, conn, "b", ChannelMarkets, nil)
	readMessages(t, m, 2)
	// The first delta may start anywhere, each gap is reported once, and each subscription has
	// its own count.
	for _, delta := range []struct {
		id  string
		seq int
	}{{"a", 7}, {"a", 8}, {"b", 1}, {"a", 10}, {"a", 11}, {"b", 3}, {"b", 4}, {"a", 14}} {
		conn.send(priceDelta(delta.id, delta.seq))
		if _, ok := nextMessage(t, m).(*MarketPriceDelta); !ok {
			t.Fatalf("delta %v did not arrive as a MarketPriceDelta", delta)
		}
	}
	// The callback ran before each delta was delivered, so every gap is in by now.
	var got []StreamGap
	for len(gaps) > 0 {
		got = append(got, <-gaps)
	}
	want := []StreamGap{{ID: "a", Expected: 9, Received: 10}, {ID: "b", Expected: 2, Received: 3}, {ID: "a", Expected: 12, Received: 14}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("gaps = %+v, want %+v", got, want)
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
		{"a delta", `{"type":"delta","id":"markets-1","sequence":5,"sub_sequence":1,"delta_last_id":"250","data":{"meta":{"type":"market_price"},"data":{}}}`, "250"},
		{"a delta without one", priceDelta("markets-1", 2), "250"},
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
