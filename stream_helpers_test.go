package therundown

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// waitTime is how long a test waits for something that should happen at once.
const waitTime = 10 * time.Second

// fastReconnect makes a stream reconnect without real waits.
var fastReconnect = WithReconnect(ReconnectConfig{InitialDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})

// withStableAfter sets how long a connection must last to count as healthy.
func withStableAfter(d time.Duration) StreamOption {
	return func(c *streamConfig) { c.stableAfter = d }
}

// withRandom replaces the source of jitter, which returns a value in [0, 1).
func withRandom(random func() float64) StreamOption {
	return func(c *streamConfig) { c.random = random }
}

// A wsServer is a local WebSocket server that a test drives by hand.
type wsServer struct {
	t      *testing.T
	srv    *httptest.Server
	accept chan *wsConn

	mu sync.Mutex
	// refuse, when set, may answer a connection request itself instead of opening a stream.
	// n counts the requests from 1.
	refuse   func(n int, w http.ResponseWriter, r *http.Request) bool
	requests []*http.Request
	conns    []*wsConn
}

// A wsConn is the server's end of one connection.
type wsConn struct {
	t    *testing.T
	conn *websocket.Conn
	// received holds the text frames the client sent.
	received chan string
	// closed receives the error that ended the connection.
	closed chan error
}

func newWSServer(t *testing.T) *wsServer {
	t.Helper()
	s := &wsServer{t: t, accept: make(chan *wsConn, 64)}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(func() {
		s.mu.Lock()
		conns := append([]*wsConn(nil), s.conns...)
		s.mu.Unlock()
		for _, c := range conns {
			c.conn.CloseNow()
		}
		s.srv.CloseClientConnections()
		s.srv.Close()
	})
	return s
}

func (s *wsServer) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, r.Clone(context.Background()))
	n := len(s.requests)
	refuse := s.refuse
	s.mu.Unlock()
	if refuse != nil && refuse(n, w, r) {
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	conn.SetReadLimit(-1)
	c := &wsConn{t: s.t, conn: conn, received: make(chan string, 256), closed: make(chan error, 1)}
	s.mu.Lock()
	s.conns = append(s.conns, c)
	s.mu.Unlock()
	s.accept <- c
	for {
		_, data, err := conn.Read(context.Background())
		if err != nil {
			c.closed <- err
			return
		}
		c.received <- string(data)
	}
}

// setRefuse sets the function that may answer connection requests itself.
func (s *wsServer) setRefuse(refuse func(n int, w http.ResponseWriter, r *http.Request) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refuse = refuse
}

// client returns a client that talks to this server with the test key.
func (s *wsServer) client(opts ...Option) *Client {
	return NewClient(append([]Option{WithAPIKey(testKey), WithBaseURL(s.srv.URL)}, opts...)...)
}

// next waits for the next connection the server accepts.
func (s *wsServer) next() *wsConn {
	s.t.Helper()
	select {
	case c := <-s.accept:
		return c
	case <-time.After(waitTime):
		s.t.Fatal("no connection arrived")
		return nil
	}
}

// requestCount returns how many connection requests arrived.
func (s *wsServer) requestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

// request returns the nth connection request, from 0.
func (s *wsServer) request(n int) *http.Request {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if n >= len(s.requests) {
		s.t.Fatalf("only %d connection requests arrived, want request %d", len(s.requests), n)
	}
	return s.requests[n]
}

// send sends a text frame to the client.
func (c *wsConn) send(text string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, []byte(text)); err != nil {
		c.t.Fatalf("server send: %v", err)
	}
}

// expect waits for the next frame from the client and returns it decoded.
func (c *wsConn) expect() map[string]any {
	c.t.Helper()
	select {
	case text := <-c.received:
		var out map[string]any
		if err := json.Unmarshal([]byte(text), &out); err != nil {
			c.t.Fatalf("the client sent %q, which is not a JSON object", text)
		}
		return out
	case <-time.After(waitTime):
		c.t.Fatal("the client sent nothing")
		return nil
	}
}

// expectNothing checks that the client sends no frame for a short while.
func (c *wsConn) expectNothing() {
	c.t.Helper()
	select {
	case text := <-c.received:
		c.t.Fatalf("the client sent %s, want nothing", text)
	case <-time.After(100 * time.Millisecond):
	}
}

// close ends the connection from the server's side with a close frame.
func (c *wsConn) close(code websocket.StatusCode, reason string) {
	go c.conn.Close(code, reason)
}

// drop ends the connection from the server's side without a close frame.
func (c *wsConn) drop() {
	c.conn.CloseNow()
}

// closeStatus waits for the connection to end and returns the close code the client sent, or
// -1 when it sent none.
func (c *wsConn) closeStatus() websocket.StatusCode {
	c.t.Helper()
	select {
	case err := <-c.closed:
		return websocket.CloseStatus(err)
	case <-time.After(waitTime):
		c.t.Fatal("the connection did not end")
		return 0
	}
}

// reader is what the tests need of a stream.
type reader interface {
	Next(ctx context.Context) (StreamMessage, error)
}

// nextMessage reads the next message of a stream, failing the test when none arrives.
func nextMessage(t *testing.T, stream reader) StreamMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	message, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	return message
}

// nextError reads from a stream until it returns an error, and returns the error and the
// messages that came before it.
func nextError(t *testing.T, stream reader) (error, []StreamMessage) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	var before []StreamMessage
	for {
		message, err := stream.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				t.Fatalf("the stream did not end: %v", err)
			}
			return err, before
		}
		before = append(before, message)
	}
}

// receive waits for a value on a channel.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitTime):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

// waitFinished waits for the goroutine of a stream to return.
func waitFinished(t *testing.T, stream *Stream) {
	t.Helper()
	select {
	case <-stream.finished:
	case <-time.After(waitTime):
		t.Fatal("the goroutine of the stream is still running")
	}
}

// A capturedFrame is one entry of testdata/stream_frames.json: a frame captured from the live
// API.
type capturedFrame struct {
	Name   string          `json:"name"`
	Stream string          `json:"stream"`
	Kind   string          `json:"kind"`
	Frame  json.RawMessage `json:"frame"`
}

var capturedFrames = sync.OnceValue(func() []capturedFrame {
	data, err := os.ReadFile(filepath.Join("testdata", "stream_frames.json"))
	if err != nil {
		panic(err)
	}
	var doc struct {
		Frames []capturedFrame `json:"frames"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		panic(err)
	}
	return doc.Frames
})

// frame returns a captured frame by name.
func frame(t *testing.T, name string) string {
	t.Helper()
	for _, f := range capturedFrames() {
		if f.Name == name {
			return string(f.Frame)
		}
	}
	t.Fatalf("no captured frame named %q", name)
	return ""
}
