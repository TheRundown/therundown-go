package therundown

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const resumeFailed = "resume_failed:reconnect_and_retry"

// drain takes what is waiting on ch.
func drain[T any](ch chan T) []T {
	var out []T
	for {
		select {
		case v := <-ch:
			out = append(out, v)
		default:
			return out
		}
	}
}

// delta is a delta frame of a subscription.
func delta(id string, subSequence int, kind, data string) string {
	return fmt.Sprintf(`{"type":"delta","id":%q,"sub_sequence":%d,"data":{"meta":{"type":%q},"data":%s}}`, id, subSequence, kind, data)
}

func assertIDs(t *testing.T, m *MultiplexedStream, want ...string) {
	t.Helper()
	if got := m.SubscriptionIDs(); !slices.Equal(got, want) {
		t.Errorf("SubscriptionIDs = %q, want %q", got, want)
	}
}

func TestSubscribe(t *testing.T) {
	m, conn, _ := newWSServer(t, nil).openMux()
	for i, channel := range []Channel{"markets", "scores", "plays", "stats", "live", "futures"} {
		id := fmt.Sprintf("%s-%d", channel, i+1)
		subscription, sent := conn.subscribe(m, "", channel, nil)
		if want := fmt.Sprintf(`{"action":"subscribe","id":%q,"channel":%q,"params":{}}`, id, channel); sent != want {
			t.Errorf("the client sent %s\n        want %s", sent, want)
		}
		if subscription.ID != id || subscription.Channel != channel {
			t.Errorf("subscription = %+v, want %s", subscription, id)
		}
		// The reader gets the server's answer too.
		if frame, ok := next(t, m).(*SubscribedFrame); !ok || frame.ID != id {
			t.Errorf("message = %#v, want the answer for %s", frame, id)
		}
	}
	// An id that is taken is not made up again.
	conn.subscribe(m, "scores-7", ChannelScores, nil)
	conn.subscribe(m, "", ChannelScores, nil)
	assertIDs(t, m, "markets-1", "scores-2", "plays-3", "stats-4", "live-5", "futures-6", "scores-7", "scores-8")

	done, cancel := context.WithCancel(background)
	cancel()
	for _, tc := range []struct {
		ctx     context.Context
		id      string
		channel Channel
		want    error
	}{
		{background, "", ChannelMarkets, fmt.Errorf("%w: id must not be empty", ErrInvalidArgument)},
		{background, "new", "nope", fmt.Errorf("%w: channel must be one of markets, scores, plays, stats, live, futures", ErrInvalidArgument)},
		{background, "live-5", ChannelLive, &StreamActionError{ID: "live-5", Code: "duplicate_id", Message: `a subscription with id "live-5" already exists`}},
		{done, "new", ChannelLive, context.Canceled},
	} {
		if _, err := m.SubscribeWithID(tc.ctx, tc.id, tc.channel, nil); !sameError(err, tc.want) {
			t.Errorf("err = %#v, want %#v", err, tc.want)
		}
	}
	conn.quiet()
	if n := len(m.SubscriptionIDs()); n != 8 {
		t.Errorf("%d subscriptions, want still 8", n)
	}
}

func TestSubscriptionParamsAsTheAPIReadsThem(t *testing.T) {
	for _, tc := range []struct {
		params SubscriptionParams
		want   string
	}{
		{SubscriptionParams{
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
		}, `{"affiliate_ids":[19,23],"after_sequence":10,"before_sequence":90,"date":"2026-12-06","event_ids":["a","b"],"event_status":"STATUS_SCHEDULED,STATUS_IN_PROGRESS","exclude_alternates_affiliate_ids":[19],"exclude_liquidity_only":true,"exclude_status":"STATUS_FINAL,STATUS_CANCELED","hide_no_markets":true,"include_live":false,"limit":50,"main_line":true,"market_ids":[1,2],"offset":"-300","participant_ids":[5,6],"participant_type":"TYPE_TEAM","resume":{"plays":{"a":3}},"snapshot":true,"sport_ids":[4,2]}`},
		// A pointer to 0 is sent, and an empty list is not.
		{SubscriptionParams{Offset: Int64(0), Limit: Int64(0), SportIDs: []int64{}, EventStatus: []string{}}, `{"limit":0,"offset":"0"}`},
	} {
		if got, _ := json.Marshal(tc.params.wire()); string(got) != tc.want {
			t.Errorf("params = %s\n  want %s", got, tc.want)
		}
	}
}

// Every way a Subscribe that waits for its answer can fail.
func TestSubscribeThatFails(t *testing.T) {
	failure := func(message string) error { return &StreamActionError{ID: "markets-1", Message: message} }
	ended := &StreamClosedError{Code: 1008, Reason: "do_not_reconnect"}
	for name, tc := range map[string]struct {
		cause func(m *MultiplexedStream, conn *wsConn, cancel func())
		want  error
		// takenBack says the client tells the server that it dropped the subscription.
		takenBack bool
		// after is what a later Subscribe gets from a stream that has ended.
		after error
	}{
		"refused": {cause: func(_ *MultiplexedStream, conn *wsConn, _ func()) {
			conn.send(`{"type":"error","id":"markets-1","code":"forbidden","message":"plan lacks channel"}`)
		}, want: &StreamActionError{ID: "markets-1", Code: "forbidden", Message: "plan lacks channel"}},
		"refused without a message": {cause: func(_ *MultiplexedStream, conn *wsConn, _ func()) {
			conn.send(`{"type":"error","id":"markets-1"}`)
		}, want: failure("the subscription was refused")},
		"removed": {cause: func(_ *MultiplexedStream, conn *wsConn, _ func()) {
			conn.send(`{"type":"unsubscribed","id":"markets-1","message":"initial snapshot failed"}`)
		}, want: failure("initial snapshot failed")},
		"removed without a message": {cause: func(_ *MultiplexedStream, conn *wsConn, _ func()) {
			conn.send(`{"type":"unsubscribed","id":"markets-1"}`)
		}, want: failure("the server removed the subscription")},
		"not answered": {want: failure("the server did not answer the subscribe within 100ms"), takenBack: true},
		"its context ended": {cause: func(_ *MultiplexedStream, _ *wsConn, cancel func()) {
			cancel()
		}, want: context.Canceled, takenBack: true},
		"unsubscribed": {cause: func(m *MultiplexedStream, _ *wsConn, _ func()) {
			m.Unsubscribe("markets-1")
		}, want: failure("the subscription was cancelled"), takenBack: true},
		"the stream was closed": {cause: func(m *MultiplexedStream, _ *wsConn, _ func()) {
			m.Close()
		}, want: failure("the stream was closed"), after: ErrStreamClosed},
		"the stream ended": {cause: func(_ *MultiplexedStream, conn *wsConn, _ func()) {
			conn.end(websocket.StatusPolicyViolation, "do_not_reconnect")
		}, want: ended, after: ended},
	} {
		t.Run(name, func(t *testing.T) {
			timeout := waitTime
			if tc.cause == nil {
				timeout = 100 * time.Millisecond
			}
			m, conn, _ := newWSServer(t, nil).openMux(WithSubscribeTimeout(timeout))
			ctx, cancel := context.WithCancel(background)
			defer cancel()
			result := make(chan error, 1)
			go func() {
				subscription, err := m.Subscribe(ctx, ChannelMarkets, nil)
				if subscription != nil {
					t.Errorf("a subscription came with the error")
				}
				result <- err
			}()
			conn.next()
			if tc.cause != nil {
				tc.cause(m, conn, cancel)
			}
			if err := receive(t, result, "the subscribe"); !sameError(err, tc.want) {
				t.Errorf("err = %v, want %v", err, tc.want)
			}
			assertIDs(t, m)
			if tc.takenBack {
				if sent := conn.next(); sent != `{"action":"unsubscribe","id":"markets-1"}` {
					t.Errorf("the client sent %s, want an unsubscribe", sent)
				}
			}
			if tc.after != nil {
				if _, err := m.Subscribe(background, ChannelMarkets, nil); !sameError(err, tc.after) {
					t.Errorf("a later Subscribe got %v, want %v", err, tc.after)
				}
			}
		})
	}
}

// An answer can come at the moment its subscribe gives up. The subscription then stays.
func TestAnAnswerWinsOverGivingUp(t *testing.T) {
	m, conn, _ := newWSServer(t, nil).openMux()
	conn.subscribe(m, "a", ChannelMarkets, nil)
	registered := m.subscriptions["a"]
	registered.answer <- nil
	if err := m.abandon(registered, context.Canceled); err != nil {
		t.Errorf("err = %v, want the server's answer", err)
	}
	assertIDs(t, m, "a")
}

func TestFramesAboutASubscription(t *testing.T) {
	m, conn, _ := newWSServer(t, nil).openMux()
	conn.subscribe(m, "a", ChannelMarkets, nil)
	conn.subscribe(m, "b", ChannelMarkets, nil)
	next(t, m)
	next(t, m)
	deliver := func(frame string) {
		conn.send(frame)
		if got := string(next(t, m).Raw()); got != frame {
			t.Errorf("message = %s, want %s", got, frame)
		}
	}
	// An error does not end a subscription that the server has accepted. An unsubscribed does.
	deliver(`{"type":"error","id":"a","code":"buffer_overflow"}`)
	assertIDs(t, m, "a", "b")
	deliver(`{"type":"unsubscribed","id":"a"}`)
	assertIDs(t, m, "b")
	// A late frame for a subscription that is gone is delivered and changes nothing.
	for _, frame := range []string{`{"type":"subscribed","id":"a"}`, `{"type":"resume_complete","id":"a","cursors":{"e1":1}}`, `{"type":"error","id":"a"}`, `{"type":"unsubscribed","id":"a"}`, delta("a", 1, "play", "{}")} {
		deliver(frame)
	}
	assertIDs(t, m, "b")

	for range 2 {
		m.Unsubscribe("b")
	}
	if sent := conn.next(); sent != `{"action":"unsubscribe","id":"b"}` {
		t.Errorf("the client sent %s, want an unsubscribe", sent)
	}
	conn.quiet()
	assertIDs(t, m)
}

func TestActions(t *testing.T) {
	m, conn, _ := newWSServer(t, nil).openMux()
	subscription, _ := conn.subscribe(m, "a", ChannelMarkets, nil)
	params := &SubscriptionParams{Date: "2026-12-06"}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{m.Snapshot("a", nil), `{"action":"snapshot","id":"a"}`},
		{m.Resync("a", params), `{"action":"resync","id":"a","params":{"date":"2026-12-06"}}`},
		{subscription.Snapshot(params), `{"action":"snapshot","id":"a","params":{"date":"2026-12-06"}}`},
		{subscription.Resync(nil), `{"action":"resync","id":"a"}`},
		{m.RequestUsage(), `{"action":"usage"}`},
	} {
		if sent := conn.next(); tc.err != nil || sent != tc.want {
			t.Errorf("the client sent %s (%v), want %s", sent, tc.err, tc.want)
		}
	}
	if err := m.Snapshot("ghost", nil); !sameError(err, &StreamActionError{ID: "ghost", Code: "not_found", Message: `there is no subscription with id "ghost"`}) {
		t.Errorf("an unknown id: err = %v", err)
	}
	conn.quiet()
}

func TestAReconnectSubscribesAgain(t *testing.T) {
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	server := newWSServer(t, func(n int, _ http.ResponseWriter, _ *http.Request) bool {
		if n == 2 {
			<-hold
		}
		return false
	})
	t.Cleanup(release)
	m, conn, closes := server.openMux()
	_, first := conn.subscribe(m, "a", ChannelMarkets, &SubscriptionParams{SportIDs: []int64{4}})
	gone, _ := conn.subscribe(m, "b", ChannelScores, nil)
	_, third := conn.subscribe(m, "c", ChannelFutures, nil)
	conn.CloseNow()
	receive(t, closes, "the loss of the connection")
	if state := m.State(); state != StreamReconnecting {
		t.Errorf("state = %q, want reconnecting", state)
	}

	// Nothing can be sent now. What changes meanwhile counts for the next connection.
	if err := m.Snapshot("a", nil); !sameError(err, &StreamActionError{ID: "a", Message: "the stream is not connected"}) {
		t.Errorf("Snapshot = %v, want that the stream is not connected", err)
	}
	if err := m.RequestUsage(); !sameError(err, &StreamActionError{Message: "the stream is not connected"}) {
		t.Errorf("RequestUsage = %v, want that the stream is not connected", err)
	}
	gone.Unsubscribe()
	result := make(chan error, 1)
	go func() {
		_, err := m.SubscribeWithID(background, "d", ChannelLive, nil)
		result <- err
	}()
	waitFor(t, "the new subscribe", func() bool { return len(m.SubscriptionIDs()) == 3 })
	release()

	conn = server.next()
	for _, want := range []string{first, third, `{"action":"subscribe","id":"d","channel":"live","params":{}}`} {
		if sent := conn.next(); sent != want {
			t.Errorf("the client sent %s\n        want %s", sent, want)
		}
	}
	conn.quiet()
	// The answer for a subscription that had one before is nothing new.
	conn.send(`{"type":"subscribed","id":"a"}`, `{"type":"subscribed","id":"d"}`)
	if err := receive(t, result, "the new subscribe"); err != nil {
		t.Errorf("Subscribe = %v", err)
	}
	assertIDs(t, m, "a", "c", "d")
}

func TestPlaysResumeAfterAReconnect(t *testing.T) {
	server := newWSServer(t, nil)
	m, conn, _ := server.openMux()
	_, asBefore := conn.subscribe(m, "a", ChannelPlays, &SubscriptionParams{EventIDs: []string{"e1", "e2"}, Snapshot: true, Limit: Int64(50), BeforeSequence: Int64(90), AfterSequence: Int64(3)})
	next(t, m)
	play := func(event string, sequence int) string {
		return delta("a", 0, "play", fmt.Sprintf(`{"event_id":%q,"sequence":%d}`, event, sequence))
	}
	resume := func(plays string) string {
		return `{"action":"subscribe","id":"a","channel":"plays","params":{"event_ids":["e1","e2"],"limit":50,"resume":{"plays":` + plays + `}}}`
	}
	for _, tc := range []struct {
		frames []string
		want   string
	}{
		// A resume needs a position for every event.
		{[]string{play("e1", 12)}, asBefore},
		// A position only moves forward.
		{[]string{play("e2", 7), play("e1", 15), play("e1", 13)}, resume(`{"e1":15,"e2":7}`)},
		{[]string{`{"type":"resume_complete","id":"a","cursors":{"e1":30,"e2":5}}`}, resume(`{"e1":30,"e2":7}`)},
	} {
		conn.send(tc.frames...)
		for range tc.frames {
			next(t, m)
		}
		conn.CloseNow()
		conn = server.next()
		if sent := conn.next(); sent != tc.want {
			t.Errorf("the client sent %s\n        want %s", sent, tc.want)
		}
	}
}

func TestWhichSubscriptionsResume(t *testing.T) {
	events := make([]string, 257)
	cursors := map[string]int{}
	for i := range events {
		events[i] = fmt.Sprintf("e%d", i)
		cursors[events[i]] = 7
	}
	positions, _ := json.Marshal(cursors)
	server := newWSServer(t, nil)
	m, conn, _ := server.openMux()
	cases := []struct {
		id      string
		channel Channel
		events  []string
		resumes bool
	}{
		{"one event", ChannelPlays, events[:1], true},
		{"the most events a resume can have", ChannelPlays, events[:256], true},
		{"too many events", ChannelPlays, events, false},
		{"no events", ChannelPlays, nil, false},
		{"another channel", ChannelLive, events[:1], false},
	}
	for _, tc := range cases {
		conn.subscribe(m, tc.id, tc.channel, &SubscriptionParams{EventIDs: tc.events})
		conn.send(fmt.Sprintf(`{"type":"resume_complete","id":%q,"cursors":%s}`, tc.id, positions))
		next(t, m)
		next(t, m)
	}
	conn.CloseNow()
	conn = server.next()
	for _, tc := range cases {
		if resumed := strings.Contains(conn.next(), `"resume"`); resumed != tc.resumes {
			t.Errorf("%s: resumed = %v, want %v", tc.id, resumed, tc.resumes)
		}
	}
}

func TestAResumeWithoutEventsResumesFromItsOwnPlays(t *testing.T) {
	server := newWSServer(t, nil)
	m, conn, _ := server.openMux()
	conn.subscribe(m, "p", ChannelPlays, &SubscriptionParams{ResumePlays: map[string]int64{"e1": 5}})
	next(t, m)
	conn.send(`{"type":"resume_complete","id":"p","cursors":{"e1":9}}`, delta("p", 1, "play", `{"event_id":"e1","sequence":10}`))
	next(t, m)
	next(t, m)
	conn.CloseNow()
	want := `{"action":"subscribe","id":"p","channel":"plays","params":{"resume":{"plays":{"e1":10}}}}`
	if got := server.next().next(); got != want {
		t.Errorf("the client sent %s\n        want %s", got, want)
	}
}

func TestAReplayTheServerCannotSendIsGivenUp(t *testing.T) {
	failures := make(chan ResumeFailure, 8)
	server := newWSServer(t, nil)
	// Every connection counts as healthy, which starts the backoff again. The failures still count.
	m, conn, _ := server.openMux(OnResumeFailed(func(f ResumeFailure) { failures <- f }), withStableAfter(0))
	_, markets := conn.subscribe(m, "m", ChannelMarkets, &SubscriptionParams{Snapshot: true})
	next(t, m)
	_, plays := conn.subscribe(m, "p", ChannelPlays, &SubscriptionParams{EventIDs: []string{"e1"}, Snapshot: true})
	next(t, m)
	conn.send(delta("p", 1, "play", `{"event_id":"e1","sequence":12}`))
	next(t, m)
	conn.CloseNow()
	expect := func(want string) {
		t.Helper()
		conn = server.next()
		// The other subscriptions come back each time.
		if got := []string{conn.next(), conn.next()}; !slices.Equal(got, []string{markets, want}) {
			t.Errorf("the client sent %s\n        want %s", got, []string{markets, want})
		}
	}
	for range 2 {
		expect(`{"action":"subscribe","id":"p","channel":"plays","params":{"event_ids":["e1"],"resume":{"plays":{"e1":12}}}}`)
		conn.end(websocket.StatusNormalClosure, resumeFailed)
	}
	// It subscribes as at first, and reports the failure once that subscription is live.
	expect(plays)
	if got := drain(failures); len(got) != 0 {
		t.Errorf("OnResumeFailed got %+v before the subscription was live", got)
	}
	conn.send(`{"type":"subscribed","id":"p"}`)
	next(t, m)
	want := []ResumeFailure{{ID: "p", Cursors: map[string]int64{"e1": 12}}}
	if got := drain(failures); !reflect.DeepEqual(got, want) {
		t.Errorf("OnResumeFailed got %+v, want %+v", got, want)
	}
	// A later reconnect asks for no replay and reports nothing more.
	conn.CloseNow()
	expect(plays)
	conn.send(`{"type":"subscribed","id":"p"}`)
	next(t, m)
	if got := drain(failures); len(got) != 0 {
		t.Errorf("OnResumeFailed got %+v again", got)
	}
}

func TestAResumeYouPassedIsGivenUpTheSameWay(t *testing.T) {
	failures := make(chan ResumeFailure, 8)
	server := newWSServer(t, nil)
	m, conn, _ := server.openMux(OnResumeFailed(func(f ResumeFailure) { failures <- f }))
	_, sent := conn.subscribe(m, "p", ChannelPlays, &SubscriptionParams{Limit: Int64(50), ResumePlays: map[string]int64{"e1": 5, "e2": 9}})
	next(t, m)
	conn.end(websocket.StatusNormalClosure, resumeFailed)
	conn = server.next()
	if got := conn.next(); got != sent {
		t.Errorf("after one failure the client sent %s\n        want %s", got, sent)
	}
	conn.end(websocket.StatusNormalClosure, resumeFailed)
	conn = server.next()
	// Its events stay the filter.
	if got, want := conn.next(), `{"action":"subscribe","id":"p","channel":"plays","params":{"event_ids":["e1","e2"],"limit":50}}`; got != want {
		t.Errorf("after two failures the client sent %s\n        want %s", got, want)
	}
	if got := drain(failures); len(got) != 0 {
		t.Errorf("OnResumeFailed got %+v before the subscription was live", got)
	}
	conn.send(`{"type":"subscribed","id":"p"}`)
	next(t, m)
	want := []ResumeFailure{{ID: "p", Cursors: map[string]int64{"e1": 5, "e2": 9}}}
	if got := drain(failures); !reflect.DeepEqual(got, want) {
		t.Errorf("OnResumeFailed got %+v, want %+v", got, want)
	}
}

func TestOnlyReplaysUnderWayCount(t *testing.T) {
	failures := make(chan ResumeFailure, 8)
	server := newWSServer(t, nil)
	// Every connection counts as healthy, as one open for more than five seconds does.
	m, conn, _ := server.openMux(OnResumeFailed(func(f ResumeFailure) { failures <- f }), withStableAfter(0))
	_, a := conn.subscribe(m, "a", ChannelPlays, &SubscriptionParams{EventIDs: []string{"e1"}})
	next(t, m)
	_, b := conn.subscribe(m, "b", ChannelPlays, &SubscriptionParams{EventIDs: []string{"e2"}})
	next(t, m)
	conn.send(delta("a", 1, "play", `{"event_id":"e1","sequence":3}`), delta("b", 1, "play", `{"event_id":"e2","sequence":4}`))
	next(t, m)
	next(t, m)
	conn.CloseNow()
	aResumes := `{"action":"subscribe","id":"a","channel":"plays","params":{"event_ids":["e1"],"resume":{"plays":{"e1":3}}}}`
	bResumes := `{"action":"subscribe","id":"b","channel":"plays","params":{"event_ids":["e2"],"resume":{"plays":{"e2":4}}}}`
	// What the stream sends on each connection, and whose replay completes before the failure.
	for i, round := range []struct {
		want      []string
		completed []string
	}{
		{[]string{aResumes, bResumes}, nil},
		{[]string{aResumes, bResumes}, []string{"a"}},
		// b failed twice in a row and is given up; a failed once since its replay completed.
		{[]string{aResumes, b}, nil},
		{[]string{aResumes, b}, nil},
		// a has now failed twice in a row too.
		{[]string{a, b}, nil},
	} {
		conn = server.next()
		if got := []string{conn.next(), conn.next()}; !slices.Equal(got, round.want) {
			t.Errorf("connection %d: the client sent %s\n        want %s", i+2, got, round.want)
		}
		// The server accepts both, and completes the replays listed, before it fails the resume.
		frames := []string{`{"type":"subscribed","id":"a"}`, `{"type":"subscribed","id":"b"}`}
		for _, id := range round.completed {
			frames = append(frames, fmt.Sprintf(`{"type":"resume_complete","id":%q,"cursors":{}}`, id))
		}
		conn.send(frames...)
		for range frames {
			next(t, m)
		}
		conn.end(websocket.StatusNormalClosure, resumeFailed)
	}
	want := []ResumeFailure{{ID: "b", Cursors: map[string]int64{"e2": 4}}, {ID: "a", Cursors: map[string]int64{"e1": 3}}}
	if got := drain(failures); !reflect.DeepEqual(got, want) {
		t.Errorf("OnResumeFailed got %+v, want %+v", got, want)
	}
}

func TestAReplayCountsAsFailedHoweverTheConnectionEnds(t *testing.T) {
	failures := make(chan ResumeFailure, 8)
	server := newWSServer(t, func(n int, w http.ResponseWriter, r *http.Request) bool {
		// The attempt after the first end with no reason is refused.
		if n == 5 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return true
		}
		return false
	})
	m, conn, _ := server.openMux(OnResumeFailed(func(f ResumeFailure) { failures <- f }))
	_, sent := conn.subscribe(m, "p", ChannelPlays, &SubscriptionParams{ResumePlays: map[string]int64{"e1": 5}})
	next(t, m)
	resumed := `{"action":"subscribe","id":"p","channel":"plays","params":{"resume":{"plays":{"e1":7}}}}`
	// Each step ends the connection, then checks what the next one sends.
	for i, step := range []struct {
		end  func()
		want string
	}{
		// Closes the server plans do not count.
		{func() { conn.end(websocket.StatusNormalClosure, "max_lifetime:reconnect_normally") }, sent},
		{func() { conn.end(websocket.StatusGoingAway, "server_draining") }, sent},
		{func() { conn.end(websocket.StatusGoingAway, "server_shutdown:retry_with_backoff") }, sent},
		// A connection that ends with no reason counts, because the reason can be lost. The
		// attempt after it is refused, and that does not count a second time.
		{func() { conn.CloseNow() }, sent},
		// A replayed play is progress, so the count starts again from the new position.
		{func() {
			conn.send(delta("p", 1, "play", `{"event_id":"e1","sequence":7}`))
			next(t, m)
			conn.CloseNow()
		}, resumed},
		{func() { conn.CloseNow() }, resumed},
	} {
		step.end()
		conn = server.next()
		if got := conn.next(); got != step.want {
			t.Errorf("step %d: the client sent %s\n        want %s", i+1, got, step.want)
		}
	}
	if got := drain(failures); len(got) != 0 {
		t.Errorf("OnResumeFailed got %+v too early", got)
	}
	// A second end in a row with no progress gives the replay up.
	conn.CloseNow()
	conn = server.next()
	if got, want := conn.next(), `{"action":"subscribe","id":"p","channel":"plays","params":{"event_ids":["e1"]}}`; got != want {
		t.Errorf("after the give-up the client sent %s\n        want %s", got, want)
	}
	conn.send(`{"type":"subscribed","id":"p"}`)
	next(t, m)
	want := []ResumeFailure{{ID: "p", Cursors: map[string]int64{"e1": 7}}}
	if got := drain(failures); !reflect.DeepEqual(got, want) {
		t.Errorf("OnResumeFailed got %+v, want %+v", got, want)
	}
	// Eight connections and the refused attempt.
	if n := server.requests.Load(); n != 9 {
		t.Errorf("%d connection requests, want 9", n)
	}
}

func TestAReplayCutShortResumesFromTheNewerPositionOfEachEvent(t *testing.T) {
	failures := make(chan ResumeFailure, 8)
	server := newWSServer(t, nil)
	m, conn, _ := server.openMux(OnResumeFailed(func(f ResumeFailure) { failures <- f }))
	conn.subscribe(m, "p", ChannelPlays, &SubscriptionParams{ResumePlays: map[string]int64{"a": 7, "b": 11}})
	next(t, m)
	// The replay delivers a play of a, then the connection ends before b and resume_complete.
	conn.send(delta("p", 1, "play", `{"event_id":"a","sequence":8}`))
	next(t, m)
	conn.CloseNow()
	// That was progress. Then two ends in a row without a new play give the replay up.
	for range 2 {
		conn = server.next()
		if got, want := conn.next(), `{"action":"subscribe","id":"p","channel":"plays","params":{"resume":{"plays":{"a":8,"b":11}}}}`; got != want {
			t.Errorf("the client sent %s\n        want %s", got, want)
		}
		conn.CloseNow()
	}
	conn = server.next()
	if got, want := conn.next(), `{"action":"subscribe","id":"p","channel":"plays","params":{"event_ids":["a","b"]}}`; got != want {
		t.Errorf("after the give-up the client sent %s\n        want %s", got, want)
	}
	conn.send(`{"type":"subscribed","id":"p"}`)
	next(t, m)
	want := []ResumeFailure{{ID: "p", Cursors: map[string]int64{"a": 8, "b": 11}}}
	if got := drain(failures); !reflect.DeepEqual(got, want) {
		t.Errorf("OnResumeFailed got %+v, want %+v", got, want)
	}
}

func TestClosingInOnResumeFailedEndsTheStream(t *testing.T) {
	var m *MultiplexedStream
	server := newWSServer(t, nil)
	m, conn, _ := server.openMux(OnResumeFailed(func(ResumeFailure) { m.Close() }))
	conn.subscribe(m, "p", ChannelPlays, &SubscriptionParams{ResumePlays: map[string]int64{"e1": 5}})
	for range 2 {
		conn.end(websocket.StatusNormalClosure, resumeFailed)
		conn = server.next()
		conn.next()
	}
	conn.send(`{"type":"subscribed","id":"p"}`)
	receive(t, m.stream.finished, "the end of the stream")
	if n := server.requests.Load(); n != 3 {
		t.Errorf("%d connection requests, want 3", n)
	}
}

func TestGapsAreReported(t *testing.T) {
	var m *MultiplexedStream
	var gaps []StreamGap
	server := newWSServer(t, nil)
	m, conn, _ := server.openMux(OnStreamGap(func(gap StreamGap) {
		gaps = append(gaps, gap)
		// The callback may use the stream.
		m.Resync(gap.ID, nil)
	}))
	_, first := conn.subscribe(m, "a", ChannelMarkets, nil)
	_, second := conn.subscribe(m, "b", ChannelMarkets, nil)
	next(t, m)
	next(t, m)
	deliver := func(id string, subSequences ...int) {
		for _, n := range subSequences {
			conn.send(delta(id, n, "market_price", "{}"))
			next(t, m)
		}
	}
	// The count may start anywhere, and each subscription has its own.
	deliver("a", 7, 8)
	deliver("b", 1)
	deliver("a", 10, 11)
	deliver("b", 3, 4)
	// A new connection counts from 1 again, which is not a gap.
	conn.CloseNow()
	conn = server.next()
	deliver("a", 1, 3)
	// The callback runs before the delta is delivered, so every gap is in by now.
	want := []StreamGap{{ID: "a", Expected: 9, Received: 10}, {ID: "b", Expected: 2, Received: 3}, {ID: "a", Expected: 2, Received: 3}}
	if !slices.Equal(gaps, want) {
		t.Errorf("gaps = %+v, want %+v", gaps, want)
	}
	for _, want := range []string{first, second, `{"action":"resync","id":"a"}`} {
		if sent := conn.next(); sent != want {
			t.Errorf("the client sent %s, want %s", sent, want)
		}
	}
}

func TestLastDeltaID(t *testing.T) {
	m, conn, _ := newWSServer(t, nil).openMux()
	if got := m.LastDeltaID(); got != "" {
		t.Errorf("LastDeltaID at first = %q, want none", got)
	}
	for _, tc := range []struct{ frame, want string }{
		{`{"type":"snapshot_complete","id":"a","delta_last_id":"100"}`, "100"},
		// Digits past 2^53 stay exact.
		{`{"type":"delta","id":"a","delta_last_id":9007199254740993}`, "9007199254740993"},
		{`{"type":"subscribed","id":"a"}`, "9007199254740993"},
	} {
		conn.send(tc.frame)
		next(t, m)
		if got := m.LastDeltaID(); got != tc.want {
			t.Errorf("LastDeltaID after %s = %q, want %q", tc.frame, got, tc.want)
		}
	}
}

func TestMultiplexedStreamFromManyGoroutines(t *testing.T) {
	m, conn, _ := newWSServer(t, nil).openMux()
	// The server accepts every subscribe and sends one price for it.
	go func() {
		for {
			select {
			case text := <-conn.received:
				var sent streamAction
				json.Unmarshal([]byte(text), &sent)
				if sent.Action == "subscribe" {
					conn.Write(background, websocket.MessageText, []byte(fmt.Sprintf(`{"type":"subscribed","id":%q}`, sent.ID)))
					conn.Write(background, websocket.MessageText, []byte(delta(sent.ID, 1, "market_price", "{}")))
				}
			case <-m.stream.finished:
				return
			}
		}
	}()
	ended := make(chan error, 1)
	go func() {
		for _, err := m.Next(background); ; _, err = m.Next(background) {
			if err != nil {
				ended <- err
				return
			}
		}
	}()
	// use subscribes, acts and unsubscribes until the rounds are over or the stream has ended.
	var users sync.WaitGroup
	use := func(rounds int) {
		defer users.Done()
		for range rounds {
			subscription, err := m.Subscribe(background, ChannelMarkets, nil)
			if err != nil {
				if m.State() != StreamClosed {
					t.Errorf("Subscribe = %v", err)
				}
				return
			}
			subscription.Resync(nil)
			m.RequestUsage()
			m.LastDeltaID()
			m.SubscriptionIDs()
			subscription.Unsubscribe()
		}
	}
	wait := func() {
		done := make(chan struct{})
		go func() { users.Wait(); close(done) }()
		receive(t, done, "the goroutines")
	}
	for range 8 {
		users.Add(1)
		go use(10)
	}
	wait()
	assertIDs(t, m)
	// Close lands while subscribes are under way.
	for range 4 {
		users.Add(1)
		go use(1 << 30)
	}
	m.Close()
	wait()
	if err := receive(t, ended, "the reader"); !errors.Is(err, ErrStreamClosed) {
		t.Errorf("the reader ended with %v, want ErrStreamClosed", err)
	}
}

func resyncHintDelta(sub string, seq, subSeq int, deltaLastID string) string {
	return fmt.Sprintf(`{"type":"delta","id":%q,"sequence":%d,"sub_sequence":%d,"delta_last_id":%q,"data":{"meta":{"type":"market_price"},"data":{}}}`, sub, seq, subSeq, deltaLastID)
}

// A resync_hint is a typed message. It is not a gap: the sub_sequence of the next delta is still
// the next number.
func TestResyncHintOnTheMultiplexedStream(t *testing.T) {
	var gaps []StreamGap
	m, conn, _ := newWSServer(t, nil).openMux(OnStreamGap(func(gap StreamGap) { gaps = append(gaps, gap) }))
	conn.subscribe(m, "nba-markets", ChannelMarkets, nil)
	next(t, m) // subscribed

	conn.send(resyncHintDelta("nba-markets", 10, 1, "10202586100"))
	next(t, m)
	conn.send(resyncHintDelta("nba-markets", 11, 2, "10202586105"))
	next(t, m)
	conn.send(`{"type":"resync_hint","id":"nba-markets","code":"history_tail_gap","message":"history tail dropped rows (queue_overflow); send resync or fetch REST snapshot/delta to catch up","sequence":812}`)
	hint, ok := next(t, m).(*ResyncHintFrame)
	if !ok {
		t.Fatal("the hint is not a *ResyncHintFrame")
	}
	if hint.ID != "nba-markets" || hint.Code != "history_tail_gap" || hint.Sequence != 812 || !strings.Contains(hint.Message, "queue_overflow") || hint.MessageType() != "resync_hint" {
		t.Errorf("hint = %+v", hint)
	}
	conn.send(resyncHintDelta("nba-markets", 813, 3, "10202586112"))
	if _, ok := next(t, m).(*MarketPriceDelta); !ok {
		t.Error("the delta after the hint is not a *MarketPriceDelta")
	}
	if len(gaps) != 0 {
		t.Errorf("OnStreamGap was called: %+v", gaps)
	}
}
