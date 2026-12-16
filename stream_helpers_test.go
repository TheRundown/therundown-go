package therundown

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// waitTime is how long a test waits for something that should happen at once.
const waitTime = 10 * time.Second

var background = context.Background()

// receive waits for a value on a channel.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitTime):
		t.Fatalf("timed out waiting for %s", what)
		panic("not reached")
	}
}

// waitFor waits until a condition holds. It is for state that has no event to wait on.
func waitFor(t *testing.T, what string, holds func() bool) {
	t.Helper()
	for deadline := time.Now().Add(waitTime); !holds(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// sameError reports whether an error is want, wraps it, or has the same type and fields.
func sameError(got, want error) bool { return errors.Is(got, want) || reflect.DeepEqual(got, want) }

// A wsServer is a local WebSocket server that a test drives by hand.
type wsServer struct {
	t        *testing.T
	url      string
	requests atomic.Int32
	accepted chan *wsConn
}

// A wsConn is the server's end of one connection.
type wsConn struct {
	*websocket.Conn
	t       *testing.T
	request *http.Request
	// received holds the text of the frames the client sent.
	received chan string
	// closed gets the close code the client sent, or -1 when it sent none.
	closed chan websocket.StatusCode
}

// newWSServer starts a server. refuse may answer the nth connection request, from 1, itself
// instead of letting it connect. It may be nil.
func newWSServer(t *testing.T, refuse func(n int, w http.ResponseWriter, r *http.Request) bool) *wsServer {
	s := &wsServer{t: t, accepted: make(chan *wsConn, 64)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n := int(s.requests.Add(1)); refuse != nil && refuse(n, w, r) {
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		conn.SetReadLimit(-1)
		c := &wsConn{conn, t, r, make(chan string, 256), make(chan websocket.StatusCode, 1)}
		s.accepted <- c
		for {
			_, data, err := conn.Read(background)
			if err != nil {
				c.closed <- websocket.CloseStatus(err)
				return
			}
			c.received <- string(data)
		}
	}))
	t.Cleanup(server.Close)
	s.url = server.URL
	return s
}

// client returns a client that talks to this server with the test key.
func (s *wsServer) client(opts ...Option) *Client {
	return NewClient(append([]Option{WithAPIKey(testKey), WithBaseURL(s.url)}, opts...)...)
}

// next waits for the next connection the server accepts.
func (s *wsServer) next() *wsConn {
	s.t.Helper()
	return receive(s.t, s.accepted, "a connection")
}

// streamOptions makes a stream reconnect without real waits and collects the calls of
// OnStreamClose.
func streamOptions(opts []StreamOption) ([]StreamOption, chan StreamCloseInfo) {
	closes := make(chan StreamCloseInfo, 256)
	return append([]StreamOption{
		WithReconnect(ReconnectConfig{InitialDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}),
		OnStreamClose(func(info StreamCloseInfo) { closes <- info }),
	}, opts...), closes
}

// open opens a markets stream. It returns the server's end of the connection and the calls of
// OnStreamClose too.
func (s *wsServer) open(opts ...StreamOption) (*Stream, *wsConn, chan StreamCloseInfo) {
	s.t.Helper()
	opts, closes := streamOptions(opts)
	stream, err := s.client().Stream.Markets(background, nil, opts...)
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { stream.Close() })
	return stream, s.next(), closes
}

// openMux does the same for a multiplexed stream.
func (s *wsServer) openMux(opts ...StreamOption) (*MultiplexedStream, *wsConn, chan StreamCloseInfo) {
	s.t.Helper()
	opts, closes := streamOptions(opts)
	stream, err := s.client().Stream.Multiplexed(background, opts...)
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { stream.Close() })
	return stream, s.next(), closes
}

// send sends frames to the client.
func (c *wsConn) send(frames ...string) {
	c.t.Helper()
	for _, frame := range frames {
		if err := c.Write(background, websocket.MessageText, []byte(frame)); err != nil {
			c.t.Fatalf("the server could not send: %v", err)
		}
	}
}

// next waits for the next frame from the client.
func (c *wsConn) next() string {
	c.t.Helper()
	return receive(c.t, c.received, "a frame from the client")
}

// quiet checks that the client sends nothing more for a short while.
func (c *wsConn) quiet() {
	c.t.Helper()
	select {
	case text := <-c.received:
		c.t.Errorf("the client sent %s, want nothing", text)
	case <-time.After(100 * time.Millisecond):
	}
}

// end closes the connection from the server's side with a close frame.
func (c *wsConn) end(code websocket.StatusCode, reason string) { go c.Close(code, reason) }

// subscribe subscribes under id, or a made-up one when id is empty, and accepts it. It returns
// the subscription and what the client sent.
func (c *wsConn) subscribe(m *MultiplexedStream, id string, channel Channel, params *SubscriptionParams) (*Subscription, string) {
	c.t.Helper()
	var subscription *Subscription
	result := make(chan error, 1)
	go func() {
		var err error
		if id == "" {
			subscription, err = m.Subscribe(background, channel, params)
		} else {
			subscription, err = m.SubscribeWithID(background, id, channel, params)
		}
		result <- err
	}()
	text := c.next()
	var sent streamAction
	json.Unmarshal([]byte(text), &sent)
	c.send(fmt.Sprintf(`{"type":"subscribed","id":%q}`, sent.ID))
	if err := receive(c.t, result, "the subscribe"); err != nil {
		c.t.Fatalf("Subscribe: %v", err)
	}
	return subscription, text
}

// next reads the next message of a stream.
func next(t *testing.T, stream interface {
	Next(context.Context) (StreamMessage, error)
}) StreamMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(background, waitTime)
	defer cancel()
	message, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	return message
}

const heartbeat = `{"meta":{"type":"heartbeat"},"data":{"now":"2026-12-06T17:46:29Z"}}`

// usage is a usage message with a number to tell it by.
func usage(number int) string {
	return fmt.Sprintf(`{"meta":{"type":"usage"},"data":{"used":%d}}`, number)
}

// number reads the next message, a usage message, and returns its number.
func number(t *testing.T, stream *Stream) int {
	t.Helper()
	message, ok := next(t, stream).(*UsageMessage)
	if !ok {
		t.Fatalf("the next message is %#v, want a usage message", message)
	}
	return int(message.Data.GetUsed())
}
