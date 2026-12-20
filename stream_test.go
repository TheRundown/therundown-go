package therundown

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// withStableAfter sets how long a connection must last to count as healthy.
func withStableAfter(d time.Duration) StreamOption {
	return func(c *streamConfig) { c.stableAfter = d }
}

// halfJitter fixes the jitter halfway. A backoff is then exactly its nominal wait, and a
// reconnect the server asked for waits 125 ms.
func halfJitter(c *streamConfig) { c.random = func() float64 { return 0.5 } }

func TestStreamDeliversMessagesUntilItIsClosed(t *testing.T) {
	stream, conn, closes := newWSServer(t, nil).open()
	if state := stream.State(); state != StreamOpen {
		t.Errorf("state = %q, want open", state)
	}
	// A Next that gives up takes no message with it.
	done, cancel := context.WithTimeout(background, 20*time.Millisecond)
	defer cancel()
	if _, err := stream.Next(done); err != context.DeadlineExceeded {
		t.Errorf("Next = %v, want context.DeadlineExceeded", err)
	}

	// Left out: a heartbeat, and what is not text or not a JSON object.
	conn.Write(background, websocket.MessageBinary, []byte(usage(0)))
	conn.send(heartbeat, "not json", "[1]")
	// The library refuses a frame over 32 KiB unless told otherwise.
	conn.send(usage(1)+strings.Repeat(" ", 64<<10), usage(2), usage(3))
	if got := []int{number(t, stream), number(t, stream)}; !slices.Equal(got, []int{1, 2}) {
		t.Errorf("messages = %v, want 1 and 2", got)
	}
	waitFor(t, "the third message", func() bool {
		stream.mu.Lock()
		defer stream.mu.Unlock()
		return len(stream.queue) == 1
	})
	if _, err := stream.Next(done); err != context.DeadlineExceeded {
		t.Errorf("Next with a done context = %v, want its error although a message waits", err)
	}

	stream.Close()
	if code := receive(t, conn.closed, "the end of the connection"); code != websocket.StatusNormalClosure {
		t.Errorf("the server saw close code %d, want 1000", code)
	}
	receive(t, stream.finished, "the stream's goroutine")
	if message, err := stream.Next(background); err != ErrStreamClosed {
		t.Errorf("Next after Close = %v, %v, want only ErrStreamClosed", message, err)
	}
	if state := stream.State(); state != StreamClosed {
		t.Errorf("state = %q, want closed", state)
	}
	if len(closes) != 0 {
		t.Errorf("OnStreamClose was called for a plain Close: %+v", <-closes)
	}
}

func TestStreamWithSeveralReaders(t *testing.T) {
	stream, conn, _ := newWSServer(t, nil).open()
	numbers, ends := make(chan int, 200), make(chan error, 4)
	for range cap(ends) {
		go func() {
			for {
				message, err := stream.Next(background)
				if err != nil {
					ends <- err
					return
				}
				numbers <- int(message.(*UsageMessage).Data.GetUsed())
			}
		}()
	}
	var got, want []int
	for n := range cap(numbers) {
		conn.send(usage(n))
		want = append(want, n)
	}
	for range want {
		got = append(got, receive(t, numbers, "a message"))
	}
	if slices.Sort(got); !slices.Equal(got, want) {
		t.Errorf("the readers got %v, want each message once", got)
	}
	stream.Close()
	for range cap(ends) {
		if err := receive(t, ends, "a waiting reader"); err != ErrStreamClosed {
			t.Errorf("a waiting Next returned %v, want ErrStreamClosed", err)
		}
	}
}

// Two messages can arrive before a reader wakes, so one signal may stand for both.
func TestNextWakesTheNextReader(t *testing.T) {
	stream, _, _ := newWSServer(t, nil).open()
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := stream.Next(background)
			results <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)
	stream.mu.Lock()
	stream.queue = []StreamMessage{&UsageMessage{}, &UsageMessage{}}
	stream.mu.Unlock()
	stream.signal()
	for range 2 {
		receive(t, results, "a waiting Next")
	}
}

func TestMessages(t *testing.T) {
	server := newWSServer(t, nil)
	stream, conn, _ := server.open(WithoutReconnect())
	conn.send(usage(1), usage(2))
	for message, err := range stream.Messages(background) {
		if err != nil || message.(*UsageMessage).Data.GetUsed() != 1 {
			t.Errorf("first = %v, %v", message, err)
		}
		break
	}
	// Leaving the loop did not close the stream. Its end comes once, after every message.
	conn.end(websocket.StatusGoingAway, "bye")
	var seen []string
	for message, err := range stream.Messages(background) {
		seen = append(seen, fmt.Sprint(message != nil, err))
	}
	if want := []string{"true <nil>", "false therundown: the stream closed with code 1001 (bye) and will not reconnect"}; !slices.Equal(seen, want) {
		t.Errorf("the loop saw %q, want %q", seen, want)
	}

	// Close ends the loop quietly.
	stream, conn, _ = server.open()
	conn.send(usage(1))
	for _, err := range stream.Messages(background) {
		if err != nil {
			t.Errorf("the loop got %v after Close", err)
		}
		stream.Close()
	}
}

func TestWhatEachStreamSendsToConnect(t *testing.T) {
	server := newWSServer(t, nil)
	// The key header always carries the client's own key.
	client := server.client(WithHeader("X-Custom", "1"), WithHeader("x-therundown-key", "intruder"), WithQuery("extra", "a b"))
	inURL := server.client(WithQueryAuth(), WithQuery("extra", "a b"))
	plain := server.client()
	markets := &MarketsStreamParams{
		SportIDs:                      []int64{2, 4},
		EventIDs:                      []string{"abc", "def"},
		MarketIDs:                     []int64{1, 2, 3},
		AffiliateIDs:                  []int64{19, 23},
		MainLine:                      true,
		IncludeLive:                   Bool(false),
		ExcludeLiquidityOnly:          true,
		ExcludeAlternatesAffiliateIDs: []int64{19},
	}
	v1 := &V1StreamParams{AffiliateIDs: []int64{0, 19}, SportIDs: []int64{2}, EventIDs: []string{"abc"}, Date: "2026-12-06", V2Prices: Bool(false)}
	for _, tc := range []struct {
		open func() (io.Closer, error)
		want string
	}{
		{
			func() (io.Closer, error) {
				return client.Stream.Markets(background, markets, WithUsageInterval(30*time.Second))
			},
			"/api/v2/ws/markets?sport_ids=2%2C4&event_ids=abc%2Cdef&market_ids=1%2C2%2C3&affiliate_ids=19%2C23&main_line=true&include_live=false&exclude_liquidity_only=true&exclude_alternates_affiliate_ids=19&usage_frames=30&extra=a+b",
		},
		{
			func() (io.Closer, error) { return client.Stream.V1(background, v1) },
			"/api/v1/ws?affiliate_ids=0%2C19&sport_ids=2&event_ids=abc&date=2026-12-06&v2_prices=0&extra=a+b",
		},
		{func() (io.Closer, error) { return client.Stream.Multiplexed(background, WithUsageInterval(0)) }, "/api/v2/ws?usage_frames=0&extra=a+b"},
		{func() (io.Closer, error) { return inURL.Stream.Markets(background, nil, WithUsageInterval(0)) }, "/api/v2/ws/markets?usage_frames=0&extra=a+b&key=" + testKey},
		// Nothing is sent for what is left out or set to its default.
		{func() (io.Closer, error) { return plain.Stream.Markets(background, nil) }, "/api/v2/ws/markets"},
		{func() (io.Closer, error) { return plain.Stream.V1(background, &V1StreamParams{V2Prices: Bool(true)}) }, "/api/v1/ws"},
		{func() (io.Closer, error) { return plain.Stream.Multiplexed(background) }, "/api/v2/ws"},
	} {
		stream, err := tc.open()
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		request := server.next().request
		if got := request.URL.String(); got != tc.want {
			t.Errorf("request = %s\n   want %s", got, tc.want)
		}
		wantKey, wantCustom := []string{testKey}, ""
		if strings.Contains(tc.want, "key=") {
			wantKey = nil
		} else if strings.Contains(tc.want, "extra") {
			wantCustom = "1"
		}
		if key := request.Header.Values("X-TheRundown-Key"); !slices.Equal(key, wantKey) {
			t.Errorf("%s: key header = %q", tc.want, key)
		}
		if agent, custom := request.UserAgent(), request.Header.Get("X-Custom"); agent != "therundown-go/"+Version || custom != wantCustom {
			t.Errorf("%s: User-Agent = %q, X-Custom = %q", tc.want, agent, custom)
		}
	}
}

func TestStreamOptionsThatAreNotValid(t *testing.T) {
	clearKeyEnv(t)
	server := newWSServer(t, nil)
	if _, err := NewClient(WithBaseURL(server.url)).Stream.Markets(background, nil); err != ErrMissingAPIKey {
		t.Errorf("no key: err = %v, want ErrMissingAPIKey", err)
	}
	if _, err := server.client(WithTimeout(-1)).Stream.V1(background, nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("an invalid client option: err = %v, want ErrInvalidArgument", err)
	}
	const reconnect, usage = "reconnect settings must not be negative", "the usage interval must be a whole number of seconds, or 0 for off"
	for _, tc := range []struct {
		option StreamOption
		want   string
	}{
		{WithReconnect(ReconnectConfig{InitialDelay: -1}), reconnect},
		{WithReconnect(ReconnectConfig{MaxDelay: -1}), reconnect},
		{WithReconnect(ReconnectConfig{MaxAttempts: -1}), reconnect},
		{WithHeartbeatTimeout(-1), "the heartbeat timeout must not be negative"},
		{WithConnectTimeout(0), "the connect timeout must be positive"},
		{WithSubscribeTimeout(0), "the subscribe timeout must be positive"},
		{WithStreamBuffer(0), "the stream buffer must be positive"},
		{WithUsageInterval(1500 * time.Millisecond), usage},
		{WithUsageInterval(-time.Second), usage},
	} {
		// Of two problems the first is reported, and an option that is nil is not one.
		_, err := server.client().Stream.Markets(background, nil, nil, tc.option, WithSubscribeTimeout(0))
		if !errors.Is(err, ErrInvalidArgument) || !strings.HasSuffix(err.Error(), ": "+tc.want) {
			t.Errorf("err = %v, want %s", err, tc.want)
		}
	}
	if n := server.requests.Load(); n != 0 {
		t.Errorf("%d connection requests were sent, want none", n)
	}
}

func TestStreamRefusedByTheAPI(t *testing.T) {
	server := newWSServer(t, func(n int, w http.ResponseWriter, r *http.Request) bool {
		w.Header().Set("CF-Ray", "ray-123")
		w.Header().Set("Location", r.URL.String())
		w.WriteHeader(403)
		fmt.Fprintf(w, `{"message":"no access to %s","required_tier":"ultra","upgrade_url":"/pricing"}`, r.URL)
		return true
	})
	client := server.client(WithQueryAuth())
	stream, err := client.Stream.Markets(background, nil)
	var refusal *APIError
	if stream != nil || !errors.As(err, &refusal) {
		t.Fatalf("Markets = %v, %v, want only an *APIError", stream, err)
	}
	// The answer repeats the URL, which holds the key.
	url := "/api/v2/ws/markets?key=[redacted]"
	got := []any{refusal.StatusCode, refusal.Method, refusal.Path, refusal.RequestID, refusal.RequiredTier, refusal.UpgradeURL, refusal.Message, refusal.Response.Header.Get("Location")}
	want := []any{403, "GET", "/api/v2/ws/markets", "ray-123", "ultra", "https://therundown.io/pricing", "no access to " + url, url}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("refusal = %v\n   want %v", got, want)
	}
	if text := err.Error() + string(refusal.Response.Body); strings.Contains(text, testKey) {
		t.Errorf("the key leaked in %q", text)
	}
	if m, err := client.Stream.Multiplexed(background); m != nil || !errors.Is(err, ErrPermissionDenied) {
		t.Errorf("Multiplexed = %v, %v, want only ErrPermissionDenied", m, err)
	}
	if n := server.requests.Load(); n != 2 {
		t.Errorf("%d connection requests, want one for each stream", n)
	}
}

func TestStreamThatCannotConnect(t *testing.T) {
	opts, _ := streamOptions(nil)
	_, err := NewClient(WithAPIKey(testKey), WithBaseURL(deadURL), WithQueryAuth()).Stream.Markets(background, nil, opts...)
	var failure *ConnectionError
	if !errors.As(err, &failure) || failure.Timeout || !strings.HasPrefix(err.Error(), "therundown: could not open the stream after 5 attempts: ") || !strings.HasSuffix(err.Error(), "connection refused. Check the API key and that the plan includes WebSocket access.") {
		t.Errorf("err = %v (%T)", err, err)
	}
	for ; err != nil; err = errors.Unwrap(err) {
		if strings.Contains(err.Error(), testKey) {
			t.Errorf("the key leaked in %q", err)
		}
	}

	server := newWSServer(t, func(n int, w http.ResponseWriter, r *http.Request) bool {
		<-r.Context().Done()
		return true
	})
	_, err = server.client().Stream.Markets(background, nil, WithConnectTimeout(30*time.Millisecond), WithReconnect(ReconnectConfig{MaxAttempts: 1}))
	if !errors.As(err, &failure) || !failure.Timeout || !strings.Contains(err.Error(), "after 1 attempt: the stream did not connect within 30ms. ") {
		t.Errorf("err = %v (%T)", err, err)
	}
}

func TestTheContextBoundsOnlyTheOpening(t *testing.T) {
	abandoned := make(chan struct{})
	server := newWSServer(t, func(n int, w http.ResponseWriter, r *http.Request) bool {
		if n == 2 {
			<-r.Context().Done()
			close(abandoned)
		}
		return n == 2
	})
	ctx, cancel := context.WithCancel(background)
	stream, err := server.client().Stream.Markets(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	cancel()
	server.next().send(usage(1))
	if got := number(t, stream); got != 1 {
		t.Errorf("message = %d after the context ended, want 1", got)
	}
	if _, err := server.client().Stream.Markets(ctx, nil); err != context.Canceled || server.requests.Load() != 1 {
		t.Errorf("a done context: err = %v after %d requests, want context.Canceled after 1", err, server.requests.Load())
	}
	ctx, cancel = context.WithTimeout(background, 50*time.Millisecond)
	defer cancel()
	if _, err := server.client().Stream.Markets(ctx, nil); err != context.DeadlineExceeded {
		t.Errorf("a deadline while connecting: err = %v", err)
	}
	receive(t, abandoned, "the stream to give up its attempt")
}

// What follows the end of a connection, or of an attempt at one: the wait before the next
// attempt, or the error that ends the stream.
func TestWhatFollowsAClose(t *testing.T) {
	refused := func(status int, body, retryAfter string) closeEvent {
		response := &Response{StatusCode: status, Header: http.Header{"Retry-After": {retryAfter}}, Body: []byte(body)}
		return closeEvent{code: 1006, refusal: errorFromResponse(response, "GET", "/api/v2/ws")}
	}
	closed := func(reason string) closeEvent { return closeEvent{code: 1001, reason: reason} }
	lost, lasted := closeEvent{code: 1006, cause: errors.New("EOF")}, closeEvent{code: 1006, healthy: true}
	const connectionLimit, dailyLimit, monthlyLimit = `{"error":"connection limit reached"}`, `{"error":"daily limit reached"}`, `{"error":"monthly limit reached"}`
	attempts := func(n int) StreamOption { return WithReconnect(ReconnectConfig{MaxAttempts: n}) }
	ownDelays := func(c *streamConfig) {
		WithoutReconnect()(c)
		WithReconnect(ReconnectConfig{InitialDelay: 10 * time.Millisecond, MaxDelay: 30 * time.Millisecond})(c)
	}
	for _, tc := range []struct {
		name string
		// first says the stream has never been open.
		first  bool
		option StreamOption
		events []closeEvent
		want   string
	}{
		{"the wait doubles up to the longest", false, nil, slices.Repeat([]closeEvent{lost}, 8), "500ms, 1s, 2s, 4s, 8s, 16s, 30s, 30s"},
		{"reconnecting is on again with other delays", false, ownDelays, []closeEvent{lost, lost, lost}, "10ms, 20ms, 30ms"},
		{"a connection that lasted starts the count again", false, attempts(3), []closeEvent{lost, lost, lasted, lost, lost}, "500ms, 1s, 500ms, 1s, 2s"},
		{"the server asks to come back", false, nil, []closeEvent{closed("max_lifetime:reconnect_normally"), closed("server_draining:deploy"), closed("idle")}, "125ms, 125ms, 2s"},
		{"the server says not to", false, nil, []closeEvent{closed("quota_exceeded:do_not_reconnect_until_reset")}, "therundown: the stream closed with code 1001 (quota_exceeded:do_not_reconnect_until_reset) and will not reconnect"},
		{"reconnecting is off", false, WithoutReconnect(), []closeEvent{lost}, "therundown: the stream closed with code 1006 and will not reconnect"},
		{"one attempt", false, attempts(1), []closeEvent{closed("idle")}, "therundown: the stream closed with code 1001 (idle) and could not be restored in 1 attempt"},
		{"two attempts", false, attempts(2), []closeEvent{lost, lost}, "500ms, therundown: the stream closed with code 1006 and could not be restored in 2 attempts: EOF"},
		{"the first connection gets five attempts", true, nil, slices.Repeat([]closeEvent{lost}, 5), "500ms, 1s, 2s, 4s, therundown: could not open the stream after 5 attempts: EOF. Check the API key and that the plan includes WebSocket access."},
		{"the first connection with reconnecting off", true, WithoutReconnect(), []closeEvent{lost}, "therundown: could not open the stream: EOF. Check the API key and that the plan includes WebSocket access."},
		{"a refusal that may pass", false, nil, []closeEvent{refused(429, connectionLimit, ""), refused(408, "", ""), refused(500, "", "")}, "500ms, 1s, 2s"},
		{"a refusal that names a wait", false, nil, []closeEvent{refused(503, "", "0"), refused(503, "", "120")}, "125ms, 2m0.125s"},
		{"a refusal that names too long a wait", false, nil, []closeEvent{refused(503, "", "121")}, "refused"},
		{"a refusal at the last attempt", true, attempts(2), []closeEvent{refused(503, "", ""), refused(503, "", "")}, "500ms, refused"},
		{"a first connection over the plan's connections", true, nil, []closeEvent{refused(429, connectionLimit, "")}, "refused"},
		{"a spent daily limit", false, nil, []closeEvent{refused(429, dailyLimit, "")}, "refused"},
		{"a spent monthly limit", false, nil, []closeEvent{refused(429, monthlyLimit, "")}, "refused"},
		{"400", false, nil, []closeEvent{refused(400, "", "")}, "refused"},
		{"499", false, nil, []closeEvent{refused(499, "", "")}, "refused"},
	} {
		stream, err := newStream(background, NewClient(WithAPIKey(testKey)), "", query{}, []StreamOption{halfJitter, tc.option})
		if err != nil {
			t.Fatal(err)
		}
		stream.everOpened = !tc.first
		var got []string
		for _, event := range tc.events {
			wait, err := stream.afterClose(event)
			if err != nil && wait != 0 {
				t.Errorf("%s: the stream ends and yet waits %s", tc.name, wait)
			}
			switch {
			case err == nil:
				got = append(got, wait.String())
			case err == error(event.refusal):
				got = append(got, "refused")
			default:
				got = append(got, err.Error())
			}
		}
		if got := strings.Join(got, ", "); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.name, got, tc.want)
		}
	}
}

func TestStreamReconnects(t *testing.T) {
	server := newWSServer(t, func(n int, w http.ResponseWriter, r *http.Request) bool {
		if n == 2 {
			w.WriteHeader(503)
		}
		return n == 2
	})
	opens := make(chan bool, 8)
	stream, conn, closes := server.open(OnStreamOpen(func(reconnected bool) { opens <- reconnected }), halfJitter)
	conn.send(usage(1))
	ended := time.Now()
	conn.end(websocket.StatusGoingAway, "max_lifetime:reconnect_normally")
	server.next().send(usage(2))
	if waited := time.Since(ended); waited < 127*time.Millisecond {
		t.Errorf("connected again after %s, want both waits first", waited)
	}
	if got := []int{number(t, stream), number(t, stream)}; !slices.Equal(got, []int{1, 2}) {
		t.Errorf("messages = %v, want 1 and 2", got)
	}
	if first, second := <-opens, receive(t, opens, "the second open"); first || !second {
		t.Errorf("OnStreamOpen got %v and %v, want false and true", first, second)
	}
	if state := stream.State(); state != StreamOpen {
		t.Errorf("state = %q, want open", state)
	}
	for _, want := range []StreamCloseInfo{
		{Code: 1001, Reason: "max_lifetime:reconnect_normally", WillReconnect: true, RetryIn: 125 * time.Millisecond},
		{Code: 1006, WillReconnect: true, RetryIn: 2 * time.Millisecond},
	} {
		if got := <-closes; got != want {
			t.Errorf("OnStreamClose got %+v, want %+v", got, want)
		}
	}
}

func TestOnlyAConnectionThatLastsIsHealthy(t *testing.T) {
	for stableAfter, want := range map[time.Duration]time.Duration{time.Hour: 2 * time.Millisecond, 0: time.Millisecond} {
		server := newWSServer(t, nil)
		_, conn, closes := server.open(halfJitter, withStableAfter(stableAfter))
		conn.CloseNow()
		server.next().CloseNow()
		receive(t, closes, "the first loss")
		if info := receive(t, closes, "the second loss"); info.RetryIn != want || info.Code != 1006 {
			t.Errorf("stable after %s: the second loss was %+v, want a wait of %s", stableAfter, info, want)
		}
	}
}

func TestStreamThatEnds(t *testing.T) {
	server := newWSServer(t, nil)
	stream, conn, closes := server.open()
	conn.send(usage(1))
	reason := "quota_exceeded:do_not_reconnect_until_reset"
	conn.end(websocket.StatusPolicyViolation, reason)
	receive(t, stream.finished, "the stream's goroutine")
	if got := <-closes; got != (StreamCloseInfo{Code: 1008, Reason: reason}) || len(closes) != 0 {
		t.Errorf("OnStreamClose got %+v and %d more", got, len(closes))
	}
	if state := stream.State(); state != StreamClosed {
		t.Errorf("state = %q, want closed", state)
	}
	// What arrived before comes first, then the error, every time.
	if got := number(t, stream); got != 1 {
		t.Errorf("message = %d, want 1", got)
	}
	for range 2 {
		if _, err := stream.Next(background); !sameError(err, &StreamClosedError{Code: 1008, Reason: reason}) {
			t.Errorf("Next = %v", err)
		}
		stream.Close()
	}
	if n := server.requests.Load(); n != 1 {
		t.Errorf("%d connection requests, want 1", n)
	}
}

func TestASilentConnectionIsReplaced(t *testing.T) {
	server := newWSServer(t, nil)
	stream, conn, closes := server.open(WithHeartbeats(), WithHeartbeatTimeout(500*time.Millisecond))
	// Heartbeats keep the connection for longer than the limit.
	for range 7 {
		time.Sleep(100 * time.Millisecond)
		conn.send(heartbeat)
		if message, ok := next(t, stream).(*HeartbeatMessage); !ok {
			t.Fatalf("message = %#v, want a heartbeat", message)
		}
	}
	if len(closes) != 0 {
		t.Errorf("the connection ended although heartbeats arrived: %+v", <-closes)
	}
	if info := receive(t, closes, "the end of the connection"); info.Code != 1006 || info.Reason != "heartbeat_timeout" || !info.WillReconnect {
		t.Errorf("OnStreamClose got %+v", info)
	}
	server.next().send(usage(1))
	if got := number(t, stream); got != 1 {
		t.Errorf("message = %d, want 1", got)
	}
	// 0 turns the check off.
	_, _, closes = server.open(WithHeartbeatTimeout(0))
	if time.Sleep(50 * time.Millisecond); len(closes) != 0 {
		t.Errorf("the connection ended without a limit: %+v", <-closes)
	}
}

func TestTooManyUnreadMessagesEndTheStream(t *testing.T) {
	stream, conn, _ := newWSServer(t, nil).open(WithStreamBuffer(2))
	conn.send(usage(1), usage(2), usage(3))
	receive(t, stream.finished, "the stream's goroutine")
	if got := []int{number(t, stream), number(t, stream)}; !slices.Equal(got, []int{1, 2}) {
		t.Errorf("messages = %v, want 1 and 2", got)
	}
	if _, err := stream.Next(background); !errors.Is(err, ErrStreamBufferOverflow) || !strings.Contains(err.Error(), "more than 2 messages") {
		t.Errorf("Next = %v, want ErrStreamBufferOverflow", err)
	}
}

func TestResyncHintOnTheMarketsStream(t *testing.T) {
	stream, conn, _ := newWSServer(t, nil).open()
	conn.send(`{"meta":{"type":"resync_hint","version":"v2","timestamp":1797440000,"timestamp_ms":1797440000123},"data":{"code":"history_tail_gap","reason":"queue_overflow","message":"history tail dropped rows; fetch REST snapshot/delta to catch up"}}`)
	hint, ok := next(t, stream).(*ResyncHintMessage)
	if !ok {
		t.Fatal("the hint is not a *ResyncHintMessage")
	}
	if hint.Data.Code != "history_tail_gap" || hint.Data.Reason != "queue_overflow" || hint.Data.Message == "" {
		t.Errorf("data = %+v", hint.Data)
	}
}
