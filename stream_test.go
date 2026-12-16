package therundown

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestMarketsStreamOpensReadsAndCloses(t *testing.T) {
	server := newWSServer(t)
	sink, closes := closeInfoSink()
	stream, err := server.client().Stream.Markets(context.Background(), &MarketsStreamParams{
		SportIDs:                      []int64{2, 4},
		EventIDs:                      []string{"abc", "def"},
		MarketIDs:                     []int64{1, 2, 3},
		AffiliateIDs:                  []int64{19, 23},
		MainLine:                      true,
		IncludeLive:                   Bool(false),
		ExcludeLiquidityOnly:          true,
		ExcludeAlternatesAffiliateIDs: []int64{19},
	}, WithUsageInterval(30*time.Second), sink)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if state := stream.State(); state != StreamOpen {
		t.Errorf("state = %q, want open", state)
	}
	conn := server.next()

	request := server.request(0)
	if request.URL.Path != "/api/v2/ws/markets" {
		t.Errorf("path = %q", request.URL.Path)
	}
	wantQuery := "sport_ids=2%2C4&event_ids=abc%2Cdef&market_ids=1%2C2%2C3&affiliate_ids=19%2C23&main_line=true&include_live=false&exclude_liquidity_only=true&exclude_alternates_affiliate_ids=19&usage_frames=30"
	if request.URL.RawQuery != wantQuery {
		t.Errorf("query = %q\n want %q", request.URL.RawQuery, wantQuery)
	}
	if key := request.Header.Get("X-TheRundown-Key"); key != testKey {
		t.Errorf("key header = %q", key)
	}
	if agent := request.Header.Get("User-Agent"); agent != "therundown-go/"+Version {
		t.Errorf("User-Agent = %q", agent)
	}

	conn.send(frame(t, "markets_price_main_line"))
	conn.send(frame(t, "markets_heartbeat"))
	// White space makes the frame larger than the 32 KiB the library allows by default.
	conn.send(frame(t, "markets_usage") + strings.Repeat(" ", 64<<10))

	price, ok := nextMessage(t, stream).(*MarketPriceMessage)
	if !ok {
		t.Fatalf("first message is not a price message")
	}
	if price.MessageType() != "market_price" || price.Meta.Type != "market_price" || price.Meta.Version != "v2" || price.Meta.Timestamp != 1796580492 {
		t.Errorf("meta = %+v", price.Meta)
	}
	if price.Data.GetPrice() != "+111" || price.Data.GetLine() != "Cincinnati Bengals" || price.Data.GetAffiliateID() != 31 || !price.Data.GetIsMainLine() {
		t.Errorf("data = %+v", price.Data)
	}
	if string(price.Raw()) != frame(t, "markets_price_main_line") {
		t.Errorf("Raw does not return the frame as sent")
	}
	// The heartbeat is hidden, so the usage message is next.
	usage, ok := nextMessage(t, stream).(*UsageMessage)
	if !ok {
		t.Fatalf("second message is not a usage message")
	}
	if usage.Data.GetRemaining() != 987500 || usage.Data.GetPeriod() != "monthly" {
		t.Errorf("usage = %+v", usage.Data)
	}

	started := time.Now()
	if err := stream.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	if took := time.Since(started); took > 2*time.Second {
		t.Errorf("Close took %s", took)
	}
	if status := conn.closeStatus(); status != websocket.StatusNormalClosure {
		t.Errorf("the server saw close code %d, want 1000", status)
	}
	if _, err := stream.Next(context.Background()); !errors.Is(err, ErrStreamClosed) {
		t.Errorf("Next after Close = %v, want ErrStreamClosed", err)
	}
	if state := stream.State(); state != StreamClosed {
		t.Errorf("state = %q, want closed", state)
	}
	if err := stream.Close(); err != nil {
		t.Errorf("second Close = %v", err)
	}
	waitFinished(t, stream)
	if len(closes) != 0 {
		t.Errorf("OnStreamClose was called for a plain Close: %+v", <-closes)
	}
}

func TestStreamNeedsAKeyAndValidOptions(t *testing.T) {
	t.Setenv("THERUNDOWN_API_KEY", "")
	t.Setenv("RUNDOWN_KEY", "")
	server := newWSServer(t)
	ctx := context.Background()
	if _, err := NewClient(WithBaseURL(server.srv.URL)).Stream.Markets(ctx, nil); !errors.Is(err, ErrMissingAPIKey) {
		t.Errorf("no key: err = %v, want ErrMissingAPIKey", err)
	}
	invalid := map[string]StreamOption{
		"negative reconnect delay":   WithReconnect(ReconnectConfig{InitialDelay: -1}),
		"negative attempts":          WithReconnect(ReconnectConfig{MaxAttempts: -1}),
		"negative heartbeat timeout": WithHeartbeatTimeout(-time.Second),
		"zero connect timeout":       WithConnectTimeout(0),
		"zero buffer":                WithStreamBuffer(0),
		"fractional usage interval":  WithUsageInterval(1500 * time.Millisecond),
		"negative usage interval":    WithUsageInterval(-time.Second),
		"zero subscribe timeout":     WithSubscribeTimeout(0),
	}
	for name, option := range invalid {
		if _, err := server.client().Stream.Markets(ctx, nil, option); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want ErrInvalidArgument", name, err)
		}
	}
	if _, err := server.client(WithTimeout(-1)).Stream.V1(ctx, nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("invalid client option: err = %v, want ErrInvalidArgument", err)
	}
	if n := server.requestCount(); n != 0 {
		t.Errorf("%d connection requests were sent, want 0", n)
	}
}

func TestStreamRefusedByTheAPI(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		retryAfter string
		body       string
		target     error
		requests   int
	}{
		{"400 ends the stream at once", 400, "", `{"error":"sport_ids must be numbers"}`, ErrBadRequest, 1},
		{"401 ends the stream at once", 401, "", `{"error":"invalid api key"}`, ErrAuthentication, 1},
		{"403 ends the stream at once", 403, "", `{"message":"WebSocket access requires a higher plan","required_tier":"ultra","upgrade_url":"/pricing"}`, ErrPermissionDenied, 1},
		{"a first 429 ends the stream at once", 429, "", `{"error":"connection limit reached"}`, ErrRateLimit, 1},
		{"500 is tried five times", 500, "", `{"error":"unavailable"}`, ErrServer, 5},
		{"a long Retry-After ends the stream at once", 503, "3600", `{"error":"unavailable"}`, ErrServer, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newWSServer(t)
			server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("CF-Ray", "ray-123")
				w.Header().Set("Retry-After", tc.retryAfter)
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
				return true
			})
			stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect)
			if stream != nil {
				t.Errorf("a stream was returned along with the error")
			}
			if !errors.Is(err, tc.target) {
				t.Fatalf("err = %v, want %v", err, tc.target)
			}
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("err is %T, want *APIError", err)
			}
			if apiErr.StatusCode != tc.status || apiErr.RequestID != "ray-123" || apiErr.Path != "/api/v2/ws/markets" || apiErr.Method != "GET" {
				t.Errorf("error = %+v", apiErr)
			}
			if tc.status == 403 && (apiErr.RequiredTier != "ultra" || apiErr.UpgradeURL != "https://therundown.io/pricing" || apiErr.Message != "WebSocket access requires a higher plan") {
				t.Errorf("403 fields = %+v", apiErr)
			}
			if n := server.requestCount(); n != tc.requests {
				t.Errorf("%d connection requests, want %d", n, tc.requests)
			}
		})
	}
}

func TestStreamRetriesARefusalAfterItsRetryAfter(t *testing.T) {
	server := newWSServer(t)
	server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
		if n > 2 {
			return false
		}
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(503)
		return true
	})
	sink, closes := closeInfoSink()
	// The backoff would wait 7.5 seconds here.
	stream, err := server.client().Stream.Markets(context.Background(), nil, sink,
		WithReconnect(ReconnectConfig{InitialDelay: 10 * time.Second}), withRandom(func() float64 { return 0 }))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	for i := 0; i < 2; i++ {
		if info := receive(t, closes, "the refusal"); info.RetryIn != 0 || !info.WillReconnect {
			t.Errorf("refusal %d = %+v, want a retry at once", i+1, info)
		}
	}
	if n := server.requestCount(); n != 3 {
		t.Errorf("%d connection requests, want 3", n)
	}
}

func TestStreamThatCannotConnect(t *testing.T) {
	// A server that is closed again: its port refuses connections.
	server := newWSServer(t)
	url := server.srv.URL
	server.srv.Close()
	client := NewClient(WithAPIKey(testKey), WithBaseURL(url), WithQueryAuth())
	stream, err := client.Stream.Markets(context.Background(), nil, fastReconnect)
	if stream != nil {
		t.Errorf("a stream was returned along with the error")
	}
	var connErr *ConnectionError
	if !errors.As(err, &connErr) {
		t.Fatalf("err = %v (%T), want *ConnectionError", err, err)
	}
	if !strings.Contains(err.Error(), "could not open the stream after 5 attempts") || !strings.Contains(err.Error(), "connection refused. Check the API key") {
		t.Errorf("message = %q", err.Error())
	}
	for e := err; e != nil; e = errors.Unwrap(e) {
		if strings.Contains(e.Error(), testKey) {
			t.Errorf("the key leaked in %q", e.Error())
		}
	}
}

func TestStreamRefusalDoesNotLeakTheKey(t *testing.T) {
	server := newWSServer(t)
	server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
		w.Header().Set("Location", "http://"+r.Host+r.URL.RequestURI())
		w.WriteHeader(401)
		w.Write([]byte(`{"message":"bad request to ` + r.URL.RequestURI() + `"}`))
		return true
	})
	_, err := server.client(WithQueryAuth()).Stream.Markets(context.Background(), nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("err = %v, want *APIError", err)
	}
	leaks := []string{err.Error(), apiErr.Message, string(apiErr.Response.Body), apiErr.Response.Header.Get("Location")}
	for _, text := range leaks {
		if strings.Contains(text, testKey) {
			t.Errorf("the key leaked in %q", text)
		}
	}
	if !strings.Contains(apiErr.Message, "key=[redacted]") {
		t.Errorf("message = %q, want the key replaced", apiErr.Message)
	}
}

func TestStreamOpenIsBoundedByTheContext(t *testing.T) {
	t.Run("a context that is already done", func(t *testing.T) {
		server := newWSServer(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := server.client().Stream.Markets(ctx, nil)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
		if n := server.requestCount(); n != 0 {
			t.Errorf("%d connection requests, want 0", n)
		}
	})
	t.Run("a deadline that passes while connecting", func(t *testing.T) {
		server := newWSServer(t)
		abandoned := make(chan struct{})
		server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
			<-r.Context().Done()
			close(abandoned)
			return true
		})
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		started := time.Now()
		_, err := server.client().Stream.Markets(ctx, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("err = %v, want context.DeadlineExceeded", err)
		}
		if took := time.Since(started); took > 3*time.Second {
			t.Errorf("the call took %s", took)
		}
		receive(t, abandoned, "the stream to give up the attempt")
	})
	t.Run("the context does not bound the stream after it opened", func(t *testing.T) {
		server := newWSServer(t)
		ctx, cancel := context.WithCancel(context.Background())
		stream, err := server.client().Stream.Markets(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		cancel()
		conn := server.next()
		conn.send(frame(t, "markets_usage"))
		if _, ok := nextMessage(t, stream).(*UsageMessage); !ok {
			t.Errorf("the stream did not keep delivering after the context ended")
		}
	})
}

func TestStreamConnectTimeout(t *testing.T) {
	server := newWSServer(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
		<-release
		return true
	})
	_, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect,
		WithConnectTimeout(30*time.Millisecond), WithReconnect(ReconnectConfig{MaxAttempts: 2}))
	var connErr *ConnectionError
	if !errors.As(err, &connErr) {
		t.Fatalf("err = %v (%T), want *ConnectionError", err, err)
	}
	if !connErr.Timeout || !strings.Contains(err.Error(), "after 2 attempts: the stream did not connect within 30ms") {
		t.Errorf("error = %q, Timeout = %v", err.Error(), connErr.Timeout)
	}
}

func TestNextHonorsItsContextAndTheStreamStaysUsable(t *testing.T) {
	server := newWSServer(t)
	stream, err := server.client().Stream.Markets(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	conn := server.next()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := stream.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Next = %v, want context.DeadlineExceeded", err)
	}
	conn.send(frame(t, "markets_usage"))
	if _, ok := nextMessage(t, stream).(*UsageMessage); !ok {
		t.Errorf("the stream did not deliver after a Next that timed out")
	}
	// A context that is already done wins over a waiting message.
	conn.send(frame(t, "markets_usage"))
	time.Sleep(50 * time.Millisecond)
	done, cancelDone := context.WithCancel(context.Background())
	cancelDone()
	if _, err := stream.Next(done); !errors.Is(err, context.Canceled) {
		t.Errorf("Next with a done context = %v, want context.Canceled", err)
	}
	if _, ok := nextMessage(t, stream).(*UsageMessage); !ok {
		t.Errorf("the waiting message was lost")
	}
}

func TestStreamReconnectsAfterAClose(t *testing.T) {
	server := newWSServer(t)
	opens := make(chan bool, 8)
	closes := make(chan StreamCloseInfo, 8)
	stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect,
		OnStreamOpen(func(reconnected bool) { opens <- reconnected }),
		OnStreamClose(func(info StreamCloseInfo) { closes <- info }))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	first := server.next()
	if reconnected := receive(t, opens, "the first open"); reconnected {
		t.Errorf("the first open reported reconnected")
	}
	first.send(frame(t, "markets_price_main_line"))
	closing := time.Now()
	first.close(websocket.StatusGoingAway, "max_lifetime:reconnect_normally")

	info := receive(t, closes, "the close callback")
	if info.Code != 1001 || info.Reason != "max_lifetime:reconnect_normally" || !info.WillReconnect || info.RetryIn > 250*time.Millisecond {
		t.Errorf("close info = %+v", info)
	}
	second := server.next()
	if waited := time.Since(closing); waited < info.RetryIn {
		t.Errorf("reconnected after %s, want at least %s", waited, info.RetryIn)
	}
	if reconnected := receive(t, opens, "the second open"); !reconnected {
		t.Errorf("the second open did not report reconnected")
	}
	second.send(frame(t, "markets_price_alternate"))

	if m, ok := nextMessage(t, stream).(*MarketPriceMessage); !ok || m.Data.GetPrice() != "+111" {
		t.Errorf("first message = %#v", m)
	}
	if m, ok := nextMessage(t, stream).(*MarketPriceMessage); !ok || m.Data.GetPrice() != "239" {
		t.Errorf("second message = %#v", m)
	}
	if state := stream.State(); state != StreamOpen {
		t.Errorf("state = %q, want open", state)
	}
	if n := server.requestCount(); n != 2 {
		t.Errorf("%d connection requests, want 2", n)
	}
}

func TestStreamEndsWhenTheServerSaysNotToReconnect(t *testing.T) {
	server := newWSServer(t)
	closes := make(chan StreamCloseInfo, 8)
	stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect,
		OnStreamClose(func(info StreamCloseInfo) { closes <- info }))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	conn := server.next()
	conn.send(frame(t, "markets_price_main_line"))
	conn.close(websocket.StatusPolicyViolation, "quota_exceeded:do_not_reconnect_until_reset")

	err, before := nextError(t, stream)
	var closed *StreamClosedError
	if !errors.As(err, &closed) {
		t.Fatalf("err = %v (%T), want *StreamClosedError", err, err)
	}
	if closed.Code != 1008 || closed.Reason != "quota_exceeded:do_not_reconnect_until_reset" {
		t.Errorf("error = %+v", closed)
	}
	if want := "therundown: the stream closed with code 1008 (quota_exceeded:do_not_reconnect_until_reset) and will not reconnect"; err.Error() != want {
		t.Errorf("message = %q", err.Error())
	}
	if len(before) != 1 {
		t.Errorf("%d messages were delivered before the error, want the 1 that arrived first", len(before))
	}
	if info := receive(t, closes, "the close callback"); info.WillReconnect || info.RetryIn != 0 || info.Code != 1008 {
		t.Errorf("close info = %+v", info)
	}
	// The error is returned every time, and the stream is closed.
	if _, again := stream.Next(context.Background()); again != err {
		t.Errorf("a second Next returned %v", again)
	}
	if state := stream.State(); state != StreamClosed {
		t.Errorf("state = %q, want closed", state)
	}
	if n := server.requestCount(); n != 1 {
		t.Errorf("%d connection requests, want 1", n)
	}
	waitFinished(t, stream)
	if len(closes) != 0 {
		t.Errorf("OnStreamClose was called again: %+v", <-closes)
	}
}

func TestStreamWithoutReconnectEndsOnTheFirstClose(t *testing.T) {
	server := newWSServer(t)
	sink, closes := closeInfoSink()
	stream, err := server.client().Stream.Markets(context.Background(), nil, WithoutReconnect(), sink)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	server.next().close(websocket.StatusGoingAway, "server_draining")
	err, _ = nextError(t, stream)
	var closed *StreamClosedError
	if !errors.As(err, &closed) || closed.Code != 1001 || closed.Reason != "server_draining" {
		t.Fatalf("err = %v (%T)", err, err)
	}
	if info := receive(t, closes, "the close callback"); info.WillReconnect || info.RetryIn != 0 || info.Code != 1001 {
		t.Errorf("close info = %+v", info)
	}
	if n := server.requestCount(); n != 1 {
		t.Errorf("%d connection requests, want 1", n)
	}
}

func TestStreamGivesUpAfterMaxAttempts(t *testing.T) {
	server := newWSServer(t)
	server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
		if n == 1 {
			return false
		}
		w.WriteHeader(502)
		return true
	})
	stream, err := server.client().Stream.Markets(context.Background(), nil,
		WithReconnect(ReconnectConfig{InitialDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond, MaxAttempts: 3}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	server.next().drop()
	err, _ = nextError(t, stream)
	// The first close counts as an attempt, then two refused connections: three in a row.
	if !errors.Is(err, ErrServer) {
		t.Fatalf("err = %v (%T), want the 502", err, err)
	}
	if n := server.requestCount(); n != 3 {
		t.Errorf("%d connection requests, want 3", n)
	}
}

func TestStreamDropsASilentConnection(t *testing.T) {
	server := newWSServer(t)
	closes := make(chan StreamCloseInfo, 8)
	stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect,
		WithHeartbeatTimeout(80*time.Millisecond),
		OnStreamClose(func(info StreamCloseInfo) { closes <- info }))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	server.next()
	info := receive(t, closes, "the close callback")
	if info.Code != 1006 || info.Reason != "heartbeat_timeout" || !info.WillReconnect {
		t.Errorf("close info = %+v", info)
	}
	server.next().send(frame(t, "markets_usage"))
	if _, ok := nextMessage(t, stream).(*UsageMessage); !ok {
		t.Errorf("no message after the reconnect")
	}
}

func TestStreamHeartbeatsKeepAConnectionAliveAndCanBeDelivered(t *testing.T) {
	server := newWSServer(t)
	closes := make(chan StreamCloseInfo, 8)
	stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect,
		WithHeartbeatTimeout(300*time.Millisecond), WithHeartbeats(),
		OnStreamClose(func(info StreamCloseInfo) { closes <- info }))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	conn := server.next()
	for i := 0; i < 6; i++ {
		time.Sleep(100 * time.Millisecond)
		conn.send(frame(t, "markets_heartbeat"))
		beat, ok := nextMessage(t, stream).(*HeartbeatMessage)
		if !ok || beat.Data.GetNow() != "2026-12-06T17:46:29Z" || beat.MessageType() != "heartbeat" {
			t.Fatalf("message %d = %#v", i, beat)
		}
	}
	select {
	case info := <-closes:
		t.Errorf("the connection was dropped although heartbeats arrived: %+v", info)
	default:
	}
}

func TestStreamBufferOverflowEndsTheStream(t *testing.T) {
	server := newWSServer(t)
	stream, err := server.client().Stream.Markets(context.Background(), nil, WithStreamBuffer(2))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	conn := server.next()
	// The third message overflows a buffer of two. The server sends no more than that: the
	// stream drops the connection at once, so a later write could fail.
	for i := 0; i < 3; i++ {
		conn.send(frame(t, "markets_usage"))
	}
	// Nothing is read until the buffer has overflowed.
	receive(t, stream.ctx.Done(), "the stream to end")
	err, before := nextError(t, stream)
	if !errors.Is(err, ErrStreamBufferOverflow) {
		t.Fatalf("err = %v, want ErrStreamBufferOverflow", err)
	}
	if !strings.Contains(err.Error(), "more than 2 messages") {
		t.Errorf("message = %q", err.Error())
	}
	if len(before) != 2 {
		t.Errorf("%d messages were delivered before the error, want 2", len(before))
	}
	waitFinished(t, stream)
}

func TestMessagesIterator(t *testing.T) {
	t.Run("ends quietly after Close", func(t *testing.T) {
		server := newWSServer(t)
		stream, err := server.client().Stream.Markets(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		conn := server.next()
		conn.send(frame(t, "markets_usage"))
		conn.send(frame(t, "markets_price_main_line"))
		seen := 0
		for message, err := range stream.Messages(context.Background()) {
			if err != nil {
				t.Fatalf("unexpected error %v", err)
			}
			if message == nil {
				t.Fatal("nil message")
			}
			seen++
			if seen == 2 {
				go stream.Close()
			}
		}
		if seen != 2 {
			t.Errorf("saw %d messages, want 2", seen)
		}
	})
	t.Run("yields the error that ended the stream once", func(t *testing.T) {
		server := newWSServer(t)
		stream, err := server.client().Stream.Markets(context.Background(), nil, WithoutReconnect())
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		conn := server.next()
		conn.send(frame(t, "markets_usage"))
		conn.close(websocket.StatusGoingAway, "bye")
		var messages, failures int
		var last error
		for message, err := range stream.Messages(context.Background()) {
			if err != nil {
				failures++
				last = err
				continue
			}
			if message != nil {
				messages++
			}
		}
		var closed *StreamClosedError
		if messages != 1 || failures != 1 || !errors.As(last, &closed) {
			t.Errorf("messages = %d, errors = %d, last = %v", messages, failures, last)
		}
	})
	t.Run("leaving the loop early does not close the stream", func(t *testing.T) {
		server := newWSServer(t)
		stream, err := server.client().Stream.Markets(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		conn := server.next()
		conn.send(frame(t, "markets_usage"))
		conn.send(frame(t, "markets_usage"))
		for range stream.Messages(context.Background()) {
			break
		}
		if _, ok := nextMessage(t, stream).(*UsageMessage); !ok {
			t.Errorf("the second message was not delivered after the loop was left")
		}
	})
}

func TestNextWakesEveryWaitingReader(t *testing.T) {
	server := newWSServer(t)
	stream, err := server.client().Stream.Markets(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := stream.Next(context.Background())
			results <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)
	// Two messages can arrive before the first reader wakes, so one signal stands for both.
	stream.mu.Lock()
	stream.queue = append(stream.queue, &UsageMessage{}, &UsageMessage{})
	stream.mu.Unlock()
	stream.signal()
	for range 2 {
		if err := receive(t, results, "a waiting Next"); err != nil {
			t.Error(err)
		}
	}
}

func TestCloseDropsMessagesNotYetRead(t *testing.T) {
	server := newWSServer(t)
	stream, err := server.client().Stream.Markets(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server.next().send(frame(t, "markets_usage"))
	waitFor(t, "the message to arrive", func() bool {
		stream.mu.Lock()
		defer stream.mu.Unlock()
		return len(stream.queue) == 1
	})
	stream.Close()
	if message, err := stream.Next(context.Background()); !errors.Is(err, ErrStreamClosed) {
		t.Errorf("Next = %v, %v, want ErrStreamClosed", message, err)
	}
}

func TestCloseWhileAReaderWaits(t *testing.T) {
	server := newWSServer(t)
	stream, err := server.client().Stream.Markets(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	server.next()
	result := make(chan error, 1)
	go func() {
		_, err := stream.Next(context.Background())
		result <- err
	}()
	time.Sleep(50 * time.Millisecond)
	stream.Close()
	if err := receive(t, result, "the waiting Next"); !errors.Is(err, ErrStreamClosed) {
		t.Errorf("the waiting Next returned %v, want ErrStreamClosed", err)
	}
	waitFinished(t, stream)
}

func TestV1Stream(t *testing.T) {
	server := newWSServer(t)
	stream, err := server.client().Stream.V1(context.Background(), &V1StreamParams{
		AffiliateIDs: []int64{0, 19},
		SportIDs:     []int64{2},
		EventIDs:     []string{"abc"},
		Date:         "2026-12-06",
		V2Prices:     Bool(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	conn := server.next()
	request := server.request(0)
	if request.URL.Path != "/api/v1/ws" || request.URL.RawQuery != "affiliate_ids=0%2C19&sport_ids=2&event_ids=abc&date=2026-12-06&v2_prices=0" {
		t.Errorf("request = %s?%s", request.URL.Path, request.URL.RawQuery)
	}
	conn.send(frame(t, "v1_moneyline"))
	line, ok := nextMessage(t, stream).(*V1LineMessage)
	if !ok || line.MessageType() != "moneyline" || line.Data.GetMoneylineAway() != "-107" || line.Data.GetLineID() != 19695058 {
		t.Errorf("moneyline = %#v", line)
	}

	plain, err := server.client().Stream.V1(context.Background(), &V1StreamParams{V2Prices: Bool(true)})
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	if query := server.request(1).URL.RawQuery; query != "" {
		t.Errorf("query without filters = %q, want none", query)
	}
}
