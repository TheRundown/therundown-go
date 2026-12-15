package therundown

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// dropEveryConnection ends each connection the server accepts as soon as it opens. It runs until
// the test ends.
func dropEveryConnection(t *testing.T, server *wsServer) {
	t.Helper()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case c := <-server.accept:
				c.drop()
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-done
	})
}

// retryIns opens a markets stream on a server that drops every connection at once, and returns
// the RetryIn of the first n closes.
func retryIns(t *testing.T, n int, opts ...StreamOption) []time.Duration {
	t.Helper()
	server := newWSServer(t)
	dropEveryConnection(t, server)
	sink, closes := closeInfoSink()
	stream, err := server.client().Stream.Markets(context.Background(), nil, append(opts, sink)...)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var out []time.Duration
	for i := 0; i < n; i++ {
		info := receive(t, closes, "a close callback")
		if !info.WillReconnect || info.Code != 1006 {
			t.Fatalf("close %d = %+v, want a dropped connection that will reconnect", i+1, info)
		}
		out = append(out, info.RetryIn)
	}
	return out
}

// ---- 18. backoff ----

func TestStreamBackoffDoublesUpToTheMaximum(t *testing.T) {
	got := retryIns(t, 4,
		withRandom(func() float64 { return 0.5 }),
		WithReconnect(ReconnectConfig{InitialDelay: 10 * time.Millisecond, MaxDelay: 40 * time.Millisecond}))
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 40 * time.Millisecond}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RetryIn = %v, want %v", got, want)
	}
}

func TestStreamBackoffStartsAgainAfterAHealthyConnection(t *testing.T) {
	// With a stable time of 0 every connection counts as healthy.
	got := retryIns(t, 4,
		withRandom(func() float64 { return 0.5 }),
		withStableAfter(0),
		WithReconnect(ReconnectConfig{InitialDelay: 10 * time.Millisecond, MaxDelay: 40 * time.Millisecond}))
	for i, d := range got {
		if d != 10*time.Millisecond {
			t.Errorf("RetryIn %d = %v, want 10ms", i+1, d)
		}
	}
}

func TestStreamBackoffJitterRange(t *testing.T) {
	// The wait is the backoff times 0.75 to 1.25, so random 0 gives 7.5 ms for a 10 ms start.
	got := retryIns(t, 2,
		withRandom(func() float64 { return 0 }),
		WithReconnect(ReconnectConfig{InitialDelay: 10 * time.Millisecond, MaxDelay: 40 * time.Millisecond}))
	want := []time.Duration{7500 * time.Microsecond, 15 * time.Millisecond}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RetryIn = %v, want %v", got, want)
	}
}

func TestStreamReconnectsAtOnceWhenTheServerAsksToComeBack(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		random float64
		want   time.Duration
	}{
		{"reconnect_normally suffix", "max_lifetime:reconnect_normally", 0, 0},
		{"server_draining", "server_draining", 0, 0},
		{"server_draining with a detail", "server_draining:deploy", 0, 0},
		{"the wait is jitter below 250 ms, not the backoff", "max_lifetime:reconnect_normally", 0.5, 125 * time.Millisecond},
		{"any other reason uses the backoff", "idle", 0, 7500 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newWSServer(t)
			sink, closes := closeInfoSink()
			random := tc.random
			stream, err := server.client().Stream.Markets(context.Background(), nil,
				WithReconnect(ReconnectConfig{InitialDelay: 10 * time.Second}),
				withRandom(func() float64 { return random }), sink)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			server.next().close(websocket.StatusGoingAway, tc.reason)
			info := receive(t, closes, "the close callback")
			if !info.WillReconnect || info.Reason != tc.reason || info.RetryIn != tc.want {
				t.Errorf("close info = %+v, want RetryIn %v", info, tc.want)
			}
		})
	}
}

// ---- 19. refusals after the stream was open ----

func TestStreamRetriesARefusalAfterItWasOpen(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusRequestTimeout} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			server := newWSServer(t)
			onOpen, opens := openSink()
			stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect, onOpen)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			first := server.next()
			if reconnected := receive(t, opens, "the first open"); reconnected {
				t.Errorf("the first open reported reconnected")
			}
			// Requests 2 and 3 are refused, the fourth connects.
			server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
				if n > 3 {
					return false
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				w.Write([]byte(`{"error":"connection limit reached"}`))
				return true
			})
			first.drop()
			second := server.next()
			if reconnected := receive(t, opens, "the second open"); !reconnected {
				t.Errorf("the second open did not report reconnected")
			}
			if n := server.requestCount(); n != 4 {
				t.Errorf("%d connection requests, want 4", n)
			}
			second.send(frame(t, "markets_usage"))
			if _, ok := nextMessage(t, stream).(*UsageMessage); !ok {
				t.Errorf("no message after the reconnect")
			}
			if state := stream.State(); state != StreamOpen {
				t.Errorf("state = %q, want open", state)
			}
		})
	}
}

func TestStreamEndsOnADailyLimitEvenAfterItWasOpen(t *testing.T) {
	server := newWSServer(t)
	sink, closes := closeInfoSink()
	stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect, sink)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	first := server.next()
	server.setRefuse(func(n int, w http.ResponseWriter, r *http.Request) bool {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte(`{"error":"daily limit reached"}`))
		return true
	})
	first.drop()
	err, _ = nextError(t, stream)
	if !errors.Is(err, ErrRateLimit) {
		t.Fatalf("err = %v (%T), want ErrRateLimit", err, err)
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 429 || apiErr.LimitType != RateLimitDaily {
		t.Errorf("error = %+v", apiErr)
	}
	if n := server.requestCount(); n != 2 {
		t.Errorf("%d connection requests, want 2 (no retry of a daily limit)", n)
	}
	if state := stream.State(); state != StreamClosed {
		t.Errorf("state = %q, want closed", state)
	}
	// The first close reconnects, the refusal then ends the stream.
	receive(t, closes, "the close callback of the dropped connection")
	if info := receive(t, closes, "the close callback of the refusal"); info.WillReconnect {
		t.Errorf("close info = %+v, want no reconnect", info)
	}
	waitFinished(t, stream)
}

// ---- 20. several readers ----

func TestStreamNextFromSeveralGoroutinesDeliversEveryFrameOnce(t *testing.T) {
	const total = 200
	server := newWSServer(t)
	stream, err := server.client().Stream.Markets(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	conn := server.next()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan int64, 2*total)
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				message, err := stream.Next(ctx)
				if err != nil {
					return
				}
				usage, ok := message.(*UsageMessage)
				if !ok {
					t.Errorf("message = %#v, want a usage message", message)
					return
				}
				got <- usage.Data.GetUsed()
			}
		}()
	}
	for i := 0; i < total; i++ {
		conn.send(fmt.Sprintf(`{"meta":{"type":"usage"},"data":{"used":%d,"remaining":1,"limit":2,"period":"monthly"}}`, i))
	}
	seen := map[int64]int{}
	for i := 0; i < total; i++ {
		seen[receive(t, got, "a frame")]++
	}
	cancel()
	readers.Wait()
	// Nothing arrives twice, so nothing is left over either.
	for len(got) > 0 {
		seen[<-got]++
	}
	for i := int64(0); i < total; i++ {
		if seen[i] != 1 {
			t.Errorf("frame %d was delivered %d times, want once", i, seen[i])
		}
	}
	if len(seen) != total {
		t.Errorf("%d distinct frames were delivered, want %d", len(seen), total)
	}
}

// ---- 21. frames that are ignored ----

func TestStreamIgnoresFramesThatAreNotJSONObjects(t *testing.T) {
	server := newWSServer(t)
	stream, err := server.client().Stream.Markets(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	conn := server.next()

	conn.send("not json")
	conn.send("[1,2]")
	conn.send(`{"broken`)
	conn.send(`"text"`)
	conn.send("42")
	conn.send("")
	// A binary message is ignored even when its bytes are a valid frame.
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	if err := conn.conn.Write(ctx, websocket.MessageBinary, []byte(`{"meta":{"type":"usage"},"data":{"used":999}}`)); err != nil {
		t.Fatal(err)
	}
	conn.send(`{"meta":{"type":"usage"},"data":{"used":1}}`)
	conn.send(`{"meta":{"type":"usage"},"data":{"used":2}}`)

	for _, want := range []int64{1, 2} {
		usage, ok := nextMessage(t, stream).(*UsageMessage)
		if !ok || usage.Data.GetUsed() != want {
			t.Fatalf("message = %#v, want the usage message %d", usage, want)
		}
	}
	if state := stream.State(); state != StreamOpen {
		t.Errorf("state = %q, want open", state)
	}
}

// ---- 22. client options reach the stream ----

func TestStreamUsesClientHeadersAndQuery(t *testing.T) {
	t.Run("headers", func(t *testing.T) {
		server := newWSServer(t)
		client := server.client(WithHeader("X-Custom", "1"), WithHeader("x-therundown-key", "intruder"))
		stream, err := client.Stream.Markets(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		request := server.request(0)
		if got := request.Header.Get("X-Custom"); got != "1" {
			t.Errorf("X-Custom = %q, want 1", got)
		}
		// The key header always carries the client's own key.
		if got := request.Header.Values("X-TheRundown-Key"); !reflect.DeepEqual(got, []string{testKey}) {
			t.Errorf("key header = %v, want only the key of the client", got)
		}
	})
	t.Run("query goes after the stream's own parameters and before the key", func(t *testing.T) {
		server := newWSServer(t)
		client := server.client(WithQueryAuth(), WithQuery("extra", "1"), WithQuery("more", "a b"))
		stream, err := client.Stream.Markets(context.Background(), &MarketsStreamParams{SportIDs: []int64{4}}, WithUsageInterval(30*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		want := "sport_ids=4&usage_frames=30&extra=1&more=a+b&key=" + testKey
		if got := server.request(0).URL.RawQuery; got != want {
			t.Errorf("query = %q\n want %q", got, want)
		}
	})
	t.Run("query with header auth", func(t *testing.T) {
		server := newWSServer(t)
		stream, err := server.client(WithQuery("extra", "1")).Stream.Markets(context.Background(), &MarketsStreamParams{SportIDs: []int64{4}})
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		if got, want := server.request(0).URL.RawQuery, "sport_ids=4&extra=1"; got != want {
			t.Errorf("query = %q, want %q", got, want)
		}
	})
	t.Run("the multiplexed stream and the V1 stream too", func(t *testing.T) {
		server := newWSServer(t)
		client := server.client(WithHeader("X-Custom", "1"), WithQuery("extra", "1"))
		m, err := client.Stream.Multiplexed(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		v1, err := client.Stream.V1(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer v1.Close()
		for i := 0; i < 2; i++ {
			request := server.request(i)
			if request.Header.Get("X-Custom") != "1" || request.URL.Query().Get("extra") != "1" {
				t.Errorf("request %d: header %q, query %q", i, request.Header.Get("X-Custom"), request.URL.RawQuery)
			}
		}
	})
}

// ---- 23. OnStreamClose ----

func TestOnStreamCloseWhenTheStreamEndsForGood(t *testing.T) {
	t.Run("the server says not to reconnect", func(t *testing.T) {
		server := newWSServer(t)
		sink, closes := closeInfoSink()
		stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect, sink)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		server.next().close(websocket.StatusPolicyViolation, "account_suspended:do_not_reconnect")
		info := receive(t, closes, "the close callback")
		if info.WillReconnect || info.RetryIn != 0 || info.Code != 1008 || info.Reason != "account_suspended:do_not_reconnect" {
			t.Errorf("close info = %+v", info)
		}
		waitFinished(t, stream)
		if len(closes) != 0 {
			t.Errorf("OnStreamClose was called again: %+v", <-closes)
		}
	})
	t.Run("reconnecting is off", func(t *testing.T) {
		server := newWSServer(t)
		sink, closes := closeInfoSink()
		stream, err := server.client().Stream.Markets(context.Background(), nil, WithoutReconnect(), sink)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		server.next().close(websocket.StatusGoingAway, "bye")
		info := receive(t, closes, "the close callback")
		if info.WillReconnect || info.RetryIn != 0 || info.Code != 1001 {
			t.Errorf("close info = %+v", info)
		}
	})
	t.Run("too many attempts in a row", func(t *testing.T) {
		server := newWSServer(t)
		sink, closes := closeInfoSink()
		stream, err := server.client().Stream.Markets(context.Background(), nil,
			WithReconnect(ReconnectConfig{InitialDelay: time.Millisecond, MaxDelay: time.Millisecond, MaxAttempts: 1}), sink)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		server.next().drop()
		info := receive(t, closes, "the close callback")
		if info.WillReconnect || info.RetryIn != 0 || info.Code != 1006 {
			t.Errorf("close info = %+v", info)
		}
		if err, _ := nextError(t, stream); !strings.Contains(err.Error(), "code 1006 and could not be restored in 1 attempt") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestOnStreamCloseIsNotCalledForAPlainClose(t *testing.T) {
	server := newWSServer(t)
	sink, closes := closeInfoSink()
	stream, err := server.client().Stream.Markets(context.Background(), nil, fastReconnect, sink)
	if err != nil {
		t.Fatal(err)
	}
	conn := server.next()
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if status := conn.closeStatus(); status != websocket.StatusNormalClosure {
		t.Errorf("the server saw close code %d, want 1000", status)
	}
	waitFinished(t, stream)
	if len(closes) != 0 {
		t.Errorf("OnStreamClose was called for a plain Close: %+v", <-closes)
	}
}
