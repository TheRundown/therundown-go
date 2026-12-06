package therundown

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	defaultHeartbeatTimeout = 45 * time.Second
	defaultConnectTimeout   = 15 * time.Second
	defaultStreamBuffer     = 65536
	defaultReconnectInitial = 500 * time.Millisecond
	defaultReconnectMax     = 30 * time.Second
	defaultSubscribeTimeout = 30 * time.Second
	// How many connection attempts in a row may fail while the stream has never been open.
	firstConnectionAttempts = 5
	// A connection that lasted this long counts as healthy, so the next wait starts small again.
	defaultStableAfter = 5 * time.Second
	// The longest Retry-After a refused connection may ask for before the stream gives up.
	maxUpgradeRetryAfter = 120 * time.Second
	streamWriteTimeout   = 10 * time.Second
)

// StreamService opens the live WebSocket streams. Reach it as client.Stream.
//
// The API has three: Markets for price changes, Multiplexed for several channels with
// snapshots over one connection, and the legacy V1.
type StreamService service

// ErrStreamClosed is returned by Next after Close.
var ErrStreamClosed = errors.New("therundown: the stream is closed")

// ErrStreamBufferOverflow matches the error that ends a stream when messages arrive faster than
// they are read and the buffer fills. Read faster, filter the stream, or raise the buffer with
// WithStreamBuffer.
var ErrStreamBufferOverflow = errors.New("therundown: stream buffer overflow")

// A StreamClosedError means the server closed a stream and the client will not reconnect: the
// close reason says not to (quota_exceeded, account_suspended, credential_revoked),
// reconnecting is turned off, or too many attempts in a row failed.
type StreamClosedError struct {
	// Code is the WebSocket close code, or 1006 when the connection dropped without one.
	Code int
	// Reason is the close reason, such as quota_exceeded:do_not_reconnect_until_reset.
	Reason string

	message string
}

// Error returns the message.
func (e *StreamClosedError) Error() string {
	if e.message != "" {
		return e.message
	}
	return fmt.Sprintf("therundown: the stream closed with code %d%s and will not reconnect", e.Code, inParens(e.Reason))
}

// A StreamActionError means a subscription or another action on the multiplexed stream did not
// go through: the server refused it, it was not answered in time, or the stream is not
// connected.
type StreamActionError struct {
	// ID is the subscription the action was about. It is empty for an action on the whole
	// connection.
	ID string
	// Code is the server's machine-readable code, such as forbidden or subscription_limit. It is
	// empty when the client itself reports the problem.
	Code string
	// Message describes what went wrong.
	Message string
}

// Error returns the message.
func (e *StreamActionError) Error() string { return "therundown: " + e.Message }

func inParens(reason string) string {
	if reason == "" {
		return ""
	}
	return " (" + reason + ")"
}

// A StreamState says where a stream is in its life.
type StreamState string

// The values of StreamState.
const (
	// StreamConnecting is the state before the first connection opens.
	StreamConnecting StreamState = "connecting"
	// StreamOpen means the stream is connected.
	StreamOpen StreamState = "open"
	// StreamReconnecting means the connection was lost and the stream is restoring it.
	StreamReconnecting StreamState = "reconnecting"
	// StreamClosed means the stream has ended for good.
	StreamClosed StreamState = "closed"
)

// A StreamCloseInfo says why a connection ended and what the stream does next. See
// OnStreamClose.
type StreamCloseInfo struct {
	// Code is the WebSocket close code, or 1006 when the connection dropped without one.
	Code int
	// Reason is the close reason, such as max_lifetime:reconnect_normally. It is empty when
	// there is none.
	Reason string
	// WillReconnect is true when the stream is going to reconnect.
	WillReconnect bool
	// RetryIn is the wait before the next attempt. It is 0 when the stream will not reconnect.
	RetryIn time.Duration
}

// A StreamGap reports that updates were missed on a subscription. See OnStreamGap.
type StreamGap struct {
	// ID is the subscription.
	ID string
	// Expected is the sub_sequence that should have arrived.
	Expected int64
	// Received is the sub_sequence that arrived instead.
	Received int64
}

// A ReconnectConfig tunes how a stream reconnects after an unexpected close. A zero field keeps
// its default.
type ReconnectConfig struct {
	// InitialDelay is the first wait. Each later wait doubles. Default: 500 ms.
	InitialDelay time.Duration
	// MaxDelay is the longest wait. Default: 30 s.
	MaxDelay time.Duration
	// MaxAttempts is how many connection attempts in a row may fail before the stream gives up.
	// Default: 5 while the stream has never been open, and no limit once it has been.
	MaxAttempts int
}

// streamConfig is everything a StreamOption can set.
type streamConfig struct {
	reconnect        bool
	initialDelay     time.Duration
	maxDelay         time.Duration
	maxAttempts      int
	heartbeatTimeout time.Duration
	connectTimeout   time.Duration
	subscribeTimeout time.Duration
	stableAfter      time.Duration
	buffer           int
	heartbeats       bool
	usage            *time.Duration
	onOpen           func(reconnected bool)
	onClose          func(StreamCloseInfo)
	onGap            func(StreamGap)
	// random returns a value in [0, 1) for jitter. It is a field so tests can replace it.
	random func() float64
	err    error
}

func (c *streamConfig) fail(format string, args ...any) {
	if c.err == nil {
		c.err = fmt.Errorf("%w: "+format, append([]any{ErrInvalidArgument}, args...)...)
	}
}

// A StreamOption configures one stream. Pass options when you open it:
//
//	stream, err := client.Stream.Markets(ctx, nil, therundown.WithHeartbeats())
//
// An invalid option makes the call return an error that matches ErrInvalidArgument.
type StreamOption func(*streamConfig)

// WithReconnect tunes the waits between reconnection attempts. A zero field keeps its default.
func WithReconnect(reconnect ReconnectConfig) StreamOption {
	return func(c *streamConfig) {
		if reconnect.InitialDelay < 0 || reconnect.MaxDelay < 0 || reconnect.MaxAttempts < 0 {
			c.fail("reconnect settings must not be negative")
			return
		}
		c.reconnect = true
		if reconnect.InitialDelay > 0 {
			c.initialDelay = reconnect.InitialDelay
		}
		if reconnect.MaxDelay > 0 {
			c.maxDelay = reconnect.MaxDelay
		}
		if reconnect.MaxAttempts > 0 {
			c.maxAttempts = reconnect.MaxAttempts
		}
	}
}

// WithoutReconnect ends the stream on the first close instead of reconnecting.
func WithoutReconnect() StreamOption {
	return func(c *streamConfig) { c.reconnect = false }
}

// WithHeartbeatTimeout sets how long the stream waits for any message, a heartbeat included,
// before it drops the connection and reconnects. The server sends a heartbeat every 15
// seconds. The default is 45 seconds. 0 turns the check off.
func WithHeartbeatTimeout(timeout time.Duration) StreamOption {
	return func(c *streamConfig) {
		if timeout < 0 {
			c.fail("the heartbeat timeout must not be negative")
			return
		}
		c.heartbeatTimeout = timeout
	}
}

// WithConnectTimeout sets the time allowed for each connection attempt. The default is 15
// seconds.
func WithConnectTimeout(timeout time.Duration) StreamOption {
	return func(c *streamConfig) {
		if timeout <= 0 {
			c.fail("the connect timeout must be positive")
			return
		}
		c.connectTimeout = timeout
	}
}

// WithStreamBuffer sets how many messages may wait to be read before the stream stops with an
// error that matches ErrStreamBufferOverflow. The default is 65536.
func WithStreamBuffer(messages int) StreamOption {
	return func(c *streamConfig) {
		if messages <= 0 {
			c.fail("the stream buffer must be positive")
			return
		}
		c.buffer = messages
	}
}

// WithHeartbeats delivers heartbeat messages too. They are hidden by default.
func WithHeartbeats() StreamOption {
	return func(c *streamConfig) { c.heartbeats = true }
}

// WithUsageInterval sets the time between usage messages, from 15 seconds to an hour, in whole
// seconds. 0 turns them off. The multiplexed stream sends one every 60 seconds unless told
// otherwise. The other streams send none unless asked.
func WithUsageInterval(interval time.Duration) StreamOption {
	return func(c *streamConfig) {
		if interval < 0 || interval%time.Second != 0 {
			c.fail("the usage interval must be a whole number of seconds, or 0 for off")
			return
		}
		c.usage = &interval
	}
}

// WithSubscribeTimeout sets how long Subscribe waits for the server's answer on the multiplexed
// stream. When the time runs out the subscription is dropped and Subscribe returns an error.
// The default is 30 seconds.
func WithSubscribeTimeout(timeout time.Duration) StreamOption {
	return func(c *streamConfig) {
		if timeout <= 0 {
			c.fail("the subscribe timeout must be positive")
			return
		}
		c.subscribeTimeout = timeout
	}
}

// OnStreamOpen sets a function to call each time a connection opens. reconnected is false for
// the first one. The function runs on the stream's own goroutine, so it must not block.
func OnStreamOpen(fn func(reconnected bool)) StreamOption {
	return func(c *streamConfig) { c.onOpen = fn }
}

// OnStreamClose sets a function to call each time a connection ends, whether or not the stream
// reconnects. The function runs on the stream's own goroutine, so it must not block.
func OnStreamClose(fn func(StreamCloseInfo)) StreamOption {
	return func(c *streamConfig) { c.onClose = fn }
}

// OnStreamGap sets a function to call when a subscription's sub_sequence skips on the
// multiplexed stream, which means updates were missed. Call Resync with the id to get a fresh
// snapshot. The function runs on the stream's own goroutine, so it must not block.
func OnStreamGap(fn func(StreamGap)) StreamOption {
	return func(c *streamConfig) { c.onGap = fn }
}

// MarketsStreamParams filters the markets stream. Leave every field unset to receive every game
// market update.
type MarketsStreamParams struct {
	// SportIDs keeps updates for these sports.
	SportIDs []int64
	// EventIDs keeps updates for these events.
	EventIDs []string
	// MarketIDs keeps updates for these markets. A pre-game ID also matches its in-play twin (1,
	// 2, 3 also match 41, 42, 43) unless IncludeLive is false.
	MarketIDs []int64
	// AffiliateIDs keeps updates from these sportsbooks.
	AffiliateIDs []int64
	// MainLine delivers main lines and leaves alternate lines out.
	MainLine bool
	// IncludeLive set to false stops pre-game market IDs from also matching their in-play twins.
	IncludeLive *bool
	// ExcludeLiquidityOnly skips updates where the size changed and the price did not.
	ExcludeLiquidityOnly bool
	// ExcludeAlternatesAffiliateIDs lists sportsbooks whose alternate-line updates are skipped
	// while that book has an open main line for the same market.
	ExcludeAlternatesAffiliateIDs []int64
}

// V1StreamParams filters the legacy V1 stream.
type V1StreamParams struct {
	// AffiliateIDs keeps messages from these sportsbooks. Include 0 to keep score messages when
	// filtering by sportsbook.
	AffiliateIDs []int64
	// SportIDs keeps V1 messages for these sports.
	SportIDs []int64
	// EventIDs keeps messages for these events.
	EventIDs []string
	// Date keeps V1 line messages whose event date matches this day, formatted YYYY-MM-DD.
	Date string
	// V2Prices set to false leaves out the V2 market_price messages this stream also carries.
	V2Prices *bool
}

// Markets opens the markets stream (/api/v2/ws/markets): one message per price change,
// filtered by params, which may be nil. WebSocket access needs a plan that includes it.
//
// Markets returns once the stream is connected. ctx bounds that wait and nothing after it: to
// end the stream, call Close. If the connection is lost later, the stream reconnects by itself.
//
// The stream delivers *MarketPriceMessage, *UsageMessage, *StreamErrorFrame and, when asked
// for, *HeartbeatMessage.
//
//	stream, err := client.Stream.Markets(ctx, &therundown.MarketsStreamParams{
//		SportIDs:  []int64{4},
//		MarketIDs: []int64{1, 2, 3},
//		MainLine:  true,
//	})
//	if err != nil {
//		return err
//	}
//	defer stream.Close()
//	for message, err := range stream.Messages(ctx) {
//		if err != nil {
//			return err
//		}
//		if price, ok := message.(*therundown.MarketPriceMessage); ok {
//			fmt.Println(price.Data.GetEventID(), price.Data.GetLine(), price.Data.GetPrice())
//		}
//	}
func (s *StreamService) Markets(ctx context.Context, params *MarketsStreamParams, opts ...StreamOption) (*Stream, error) {
	if params == nil {
		params = &MarketsStreamParams{}
	}
	var q query
	q.ints("sport_ids", params.SportIDs)
	q.strs("event_ids", params.EventIDs)
	q.ints("market_ids", params.MarketIDs)
	q.ints("affiliate_ids", params.AffiliateIDs)
	q.flagTrue("main_line", params.MainLine)
	q.boolean("include_live", params.IncludeLive)
	q.flagTrue("exclude_liquidity_only", params.ExcludeLiquidityOnly)
	q.ints("exclude_alternates_affiliate_ids", params.ExcludeAlternatesAffiliateIDs)
	stream, err := newStream(s.client, "/api/v2/ws/markets", q, false, opts)
	if err != nil {
		return nil, err
	}
	if err := stream.start(ctx); err != nil {
		return nil, err
	}
	return stream, nil
}

// V1 opens the legacy V1 stream (/api/v1/ws): V1 line and score changes, plus V2 price changes
// unless V2Prices is false. params may be nil. New integrations should use Markets or
// Multiplexed.
//
// V1 returns once the stream is connected. ctx bounds that wait and nothing after it: to end
// the stream, call Close.
//
// The stream delivers *V1LineMessage, *ScoreMessage, *MarketPriceMessage, *UsageMessage,
// *StreamErrorFrame and, when asked for, *HeartbeatMessage.
func (s *StreamService) V1(ctx context.Context, params *V1StreamParams, opts ...StreamOption) (*Stream, error) {
	if params == nil {
		params = &V1StreamParams{}
	}
	var q query
	q.ints("affiliate_ids", params.AffiliateIDs)
	q.ints("sport_ids", params.SportIDs)
	q.strs("event_ids", params.EventIDs)
	q.str("date", params.Date)
	if params.V2Prices != nil && !*params.V2Prices {
		q.add("v2_prices", "0")
	}
	stream, err := newStream(s.client, "/api/v1/ws", q, true, opts)
	if err != nil {
		return nil, err
	}
	if err := stream.start(ctx); err != nil {
		return nil, err
	}
	return stream, nil
}

// A Stream is a live WebSocket stream that reconnects by itself. Read it with Next or
// Messages, and call Close when you are done with it.
//
// A Stream is safe for use by several goroutines.
type Stream struct {
	cfg   config
	opt   streamConfig
	path  string
	query query
	// v1 marks the legacy stream, where a message of an unknown type is a V1 line change.
	v1    bool
	hooks streamHooks

	// ctx ends when the stream ends. It stops a connection attempt or a wait between two.
	ctx    context.Context
	cancel context.CancelFunc
	// opened is closed when the first connection opens.
	opened chan struct{}
	// done is closed when the stream ends for good.
	done chan struct{}
	// finished is closed when the stream's goroutine has returned.
	finished chan struct{}
	// wake holds a token when a message is waiting.
	wake chan struct{}

	mu         sync.Mutex
	state      StreamState
	conn       *websocket.Conn
	generation uint64
	everOpened bool
	queue      []StreamMessage
	err        error
	openOnce   sync.Once
}

// streamHooks let the multiplexed stream follow what happens on the connection.
type streamHooks struct {
	// connected runs each time a connection opens, before any of its messages is read.
	connected func(conn *websocket.Conn, generation uint64, reconnected bool)
	// frame runs for every message, before it is queued.
	frame func(head *frameHead, message StreamMessage)
	// ended runs once, when the stream ends, with the error that ended it, if any.
	ended func(err error)
}

func newStream(client *Client, path string, q query, v1 bool, opts []StreamOption) (*Stream, error) {
	cfg := client.t.cfg
	if cfg.err != nil {
		return nil, cfg.err
	}
	opt := streamConfig{
		reconnect:        true,
		initialDelay:     defaultReconnectInitial,
		maxDelay:         defaultReconnectMax,
		heartbeatTimeout: defaultHeartbeatTimeout,
		connectTimeout:   defaultConnectTimeout,
		subscribeTimeout: defaultSubscribeTimeout,
		stableAfter:      defaultStableAfter,
		buffer:           defaultStreamBuffer,
		random:           rand.Float64,
	}
	for _, apply := range opts {
		if apply != nil {
			apply(&opt)
		}
	}
	if opt.err != nil {
		return nil, opt.err
	}
	if cfg.apiKey == "" {
		return nil, ErrMissingAPIKey
	}
	if opt.usage != nil {
		q.add("usage_frames", strconv.FormatInt(int64(*opt.usage/time.Second), 10))
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Stream{
		cfg:      cfg,
		opt:      opt,
		path:     path,
		query:    q,
		v1:       v1,
		ctx:      ctx,
		cancel:   cancel,
		opened:   make(chan struct{}),
		done:     make(chan struct{}),
		finished: make(chan struct{}),
		wake:     make(chan struct{}, 1),
		state:    StreamConnecting,
	}, nil
}

// start connects the stream and waits until it is open, has failed, or ctx is done.
func (s *Stream) start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		s.Close()
		close(s.finished)
		return err
	}
	go s.run()
	select {
	case <-s.opened:
		return nil
	case <-s.done:
		// The stream may have opened and failed at once; then the error waits in Next.
		select {
		case <-s.opened:
			return nil
		default:
		}
		return s.endError()
	case <-ctx.Done():
		s.Close()
		return ctx.Err()
	}
}

// Next returns the next message. It waits until one arrives, ctx is done, or the stream ends.
//
// An error other than ctx's own means the stream has ended for good: ErrStreamClosed after
// Close, and otherwise the reason, such as an *APIError when the API refuses the key or the
// plan, a *StreamClosedError when the server says not to reconnect, or a *ConnectionError when
// the connection could not be restored. Messages that arrived before the stream ended are
// returned first. A lost connection is not an error: the stream reconnects and Next keeps
// waiting.
func (s *Stream) Next(ctx context.Context) (StreamMessage, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if len(s.queue) > 0 {
			message := s.queue[0]
			s.queue[0] = nil
			s.queue = s.queue[1:]
			more := len(s.queue) > 0
			s.mu.Unlock()
			if more {
				s.signal()
			}
			return message, nil
		}
		if s.state == StreamClosed {
			err := s.err
			s.mu.Unlock()
			if err == nil {
				err = ErrStreamClosed
			}
			return nil, err
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.wake:
		case <-s.done:
		}
	}
}

// Messages returns an iterator over the messages of the stream, for a range loop:
//
//	for message, err := range stream.Messages(ctx) {
//		if err != nil {
//			return err
//		}
//		// ...
//	}
//
// The loop ends quietly after Close. An error, from ctx or because the stream ended for good,
// is yielded once as the second value and ends the loop. Leaving the loop early does not close
// the stream.
func (s *Stream) Messages(ctx context.Context) iter.Seq2[StreamMessage, error] {
	return func(yield func(StreamMessage, error) bool) {
		for {
			message, err := s.Next(ctx)
			if err != nil {
				if !errors.Is(err, ErrStreamClosed) {
					yield(nil, err)
				}
				return
			}
			if !yield(message, nil) {
				return
			}
		}
	}
}

// Close closes the stream for good. The connection ends with code 1000, a waiting Next
// returns ErrStreamClosed, and messages not yet read are dropped. Close is safe to call more
// than once. It always returns nil.
func (s *Stream) Close() error {
	s.mu.Lock()
	if s.state == StreamClosed {
		s.mu.Unlock()
		return nil
	}
	conn := s.shutdownLocked()
	s.queue = nil
	s.mu.Unlock()
	s.cancel()
	if s.hooks.ended != nil {
		s.hooks.ended(nil)
	}
	if conn != nil {
		// A close handshake: the read loop sees the server's answer and ends.
		conn.Close(websocket.StatusNormalClosure, "")
	}
	return nil
}

// State returns where the stream is in its life.
func (s *Stream) State() StreamState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// shutdownLocked marks the stream closed and returns the connection to close, if any.
func (s *Stream) shutdownLocked() *websocket.Conn {
	s.state = StreamClosed
	conn := s.conn
	s.conn = nil
	close(s.done)
	return conn
}

// fail ends the stream with an error. Messages already received can still be read first.
func (s *Stream) fail(err error) {
	s.mu.Lock()
	if s.state == StreamClosed {
		s.mu.Unlock()
		return
	}
	s.err = err
	conn := s.shutdownLocked()
	s.mu.Unlock()
	s.cancel()
	if s.hooks.ended != nil {
		s.hooks.ended(err)
	}
	if conn != nil {
		conn.CloseNow()
	}
}

// endError returns why the stream ended.
func (s *Stream) endError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	return ErrStreamClosed
}

func (s *Stream) closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state == StreamClosed
}

func (s *Stream) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// current returns the open connection and its number, or nil when the stream is not connected.
func (s *Stream) current() (*websocket.Conn, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != StreamOpen {
		return nil, 0
	}
	return s.conn, s.generation
}

// write sends a JSON action on a connection. It reports whether the action was written.
func writeJSON(conn *websocket.Conn, action any) bool {
	if conn == nil {
		return false
	}
	data, err := json.Marshal(action)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), streamWriteTimeout)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, data) == nil
}

// A closeEvent describes how one connection, or one attempt at one, ended.
type closeEvent struct {
	code     int
	reason   string
	wasOpen  bool
	openedAt time.Time
	// refusal is set when the API answered the connection attempt with an error status.
	refusal *APIError
	// cause says what went wrong, for the message of a later error.
	cause error
	// timedOut is true when the attempt did not connect in time.
	timedOut bool
}

// run connects, reads, and reconnects until the stream ends.
func (s *Stream) run() {
	defer close(s.finished)
	// closes counts the closes in a row since the last healthy connection and sets the wait.
	// failed counts the attempts in a row that did not give a healthy connection.
	closes, failed := 0, 0
	for {
		event := s.session()
		if s.closed() {
			return
		}
		delay, ending := s.afterClose(event, &closes, &failed)
		if ending != nil {
			if s.opt.onClose != nil {
				s.opt.onClose(StreamCloseInfo{Code: event.code, Reason: event.reason})
			}
			s.fail(ending)
			return
		}
		s.mu.Lock()
		if s.state == StreamClosed {
			s.mu.Unlock()
			return
		}
		s.state = StreamReconnecting
		s.mu.Unlock()
		if s.opt.onClose != nil {
			s.opt.onClose(StreamCloseInfo{Code: event.code, Reason: event.reason, WillReconnect: true, RetryIn: delay})
		}
		if sleep(s.ctx, delay) != nil {
			return
		}
	}
}

// session makes one connection and reads it until it ends.
func (s *Stream) session() closeEvent {
	conn, event := s.dial()
	if conn == nil {
		return event
	}
	s.mu.Lock()
	if s.state == StreamClosed {
		s.mu.Unlock()
		conn.Close(websocket.StatusNormalClosure, "")
		return closeEvent{code: int(websocket.StatusNormalClosure)}
	}
	reconnected := s.everOpened
	s.everOpened = true
	s.state = StreamOpen
	s.conn = conn
	s.generation++
	generation := s.generation
	s.mu.Unlock()
	openedAt := time.Now()

	if s.hooks.connected != nil {
		s.hooks.connected(conn, generation, reconnected)
	}
	s.openOnce.Do(func() { close(s.opened) })
	if s.opt.onOpen != nil {
		s.opt.onOpen(reconnected)
	}

	event = s.read(conn)
	event.wasOpen = true
	event.openedAt = openedAt
	s.mu.Lock()
	if s.conn == conn {
		s.conn = nil
	}
	s.mu.Unlock()
	conn.CloseNow()
	return event
}

// target returns the URL and the headers of the connection request.
func (s *Stream) target() (string, http.Header) {
	target := s.cfg.baseURL + s.path
	all := query{pairs: append(append([][2]string(nil), s.query.pairs...), s.cfg.extraQuery...)}
	if s.cfg.queryAuth {
		all.add("key", s.cfg.apiKey)
	}
	if encoded := all.encode(); encoded != "" {
		target += "?" + encoded
	}
	header := http.Header{}
	header.Set("User-Agent", userAgent)
	for name, values := range s.cfg.header {
		header[http.CanonicalHeaderKey(name)] = append([]string(nil), values...)
	}
	if !s.cfg.queryAuth {
		header.Del("X-TheRundown-Key")
		header["X-TheRundown-Key"] = []string{s.cfg.apiKey}
	}
	return target, header
}

// dial makes one connection attempt.
func (s *Stream) dial() (*websocket.Conn, closeEvent) {
	ctx, cancel := context.WithTimeout(s.ctx, s.opt.connectTimeout)
	defer cancel()
	target, header := s.target()
	conn, res, err := websocket.Dial(ctx, target, &websocket.DialOptions{
		HTTPClient: s.cfg.httpClient,
		HTTPHeader: header,
	})
	if err == nil {
		// A snapshot can be large, so the library's 32 KiB limit per message is lifted.
		conn.SetReadLimit(-1)
		return conn, closeEvent{}
	}
	event := closeEvent{code: int(websocket.StatusAbnormalClosure)}
	if res != nil && res.StatusCode != http.StatusSwitchingProtocols {
		// The API answered the request with an error instead of opening the stream.
		var body []byte
		if res.Body != nil {
			body, _ = io.ReadAll(res.Body)
		}
		response := &Response{
			StatusCode: res.StatusCode,
			Header:     safeHeader(res.Header, &s.cfg),
			Body:       []byte(redact(string(body), s.cfg.apiKey)),
		}
		refusal := errorFromResponse(response, http.MethodGet, s.path)
		refusal.Message = redact(refusal.Message, s.cfg.apiKey)
		event.refusal = refusal
		event.cause = refusal
		return nil, event
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		event.reason = "connect_timeout"
		event.timedOut = true
		event.cause = fmt.Errorf("the stream did not connect within %s", s.opt.connectTimeout)
		return nil, event
	}
	// A *url.Error prints the request URL, which can hold the key. Its inner error does not.
	cause := err
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		cause = urlErr.Err
	}
	event.cause = errors.New(redact(cause.Error(), s.cfg.apiKey))
	return nil, event
}

// read delivers the messages of one connection until it ends.
func (s *Stream) read(conn *websocket.Conn) closeEvent {
	// The context is not the stream's own: Close ends the connection with a close handshake,
	// which the read must stay alive to see.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	timeout := s.opt.heartbeatTimeout
	var silent atomic.Bool
	var watchdog *time.Timer
	if timeout > 0 {
		watchdog = time.AfterFunc(timeout, func() {
			silent.Store(true)
			cancel()
		})
		defer watchdog.Stop()
	}
	for {
		kind, data, err := conn.Read(ctx)
		if err != nil {
			if silent.Load() {
				return closeEvent{
					code:   int(websocket.StatusAbnormalClosure),
					reason: "heartbeat_timeout",
					cause:  fmt.Errorf("no message arrived for %s, so the connection was dropped", timeout),
				}
			}
			var closeErr websocket.CloseError
			if errors.As(err, &closeErr) {
				return closeEvent{code: int(closeErr.Code), reason: closeErr.Reason}
			}
			return closeEvent{code: int(websocket.StatusAbnormalClosure), cause: errors.New(redact(err.Error(), s.cfg.apiKey))}
		}
		if watchdog != nil {
			watchdog.Reset(timeout)
		}
		if kind != websocket.MessageText {
			continue
		}
		if !s.deliver(data) {
			return closeEvent{code: int(websocket.StatusNormalClosure)}
		}
	}
}

// deliver turns a frame into a message and queues it. It reports false when the stream has
// ended.
func (s *Stream) deliver(data []byte) bool {
	head, message := decodeFrame(data, s.v1)
	if message == nil {
		return true
	}
	if s.hooks.frame != nil {
		s.hooks.frame(head, message)
	}
	if _, heartbeat := message.(*HeartbeatMessage); heartbeat && !s.opt.heartbeats {
		return true
	}
	s.mu.Lock()
	if s.state == StreamClosed {
		s.mu.Unlock()
		return false
	}
	if len(s.queue) >= s.opt.buffer {
		s.mu.Unlock()
		s.fail(fmt.Errorf("%w: more than %d messages were waiting to be read", ErrStreamBufferOverflow, s.opt.buffer))
		return false
	}
	s.queue = append(s.queue, message)
	s.mu.Unlock()
	s.signal()
	return true
}

// afterClose decides what follows the end of a connection: the wait before the next attempt,
// or the error that ends the stream.
func (s *Stream) afterClose(event closeEvent, closes, failed *int) (time.Duration, error) {
	// A connection that stayed open was healthy: its loss starts a new count.
	healthy := event.wasOpen && time.Since(event.openedAt) >= s.opt.stableAfter
	if healthy {
		*closes, *failed = 0, 0
	}
	s.mu.Lock()
	everOpened := s.everOpened
	s.mu.Unlock()

	delay := time.Duration(-1)
	var ending error
	if refusal := event.refusal; refusal != nil {
		status := refusal.StatusCode
		limitReached := refusal.LimitType == RateLimitDaily || refusal.LimitType == RateLimitMonthly
		switch {
		case (status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests) || limitReached:
			ending = refusal
		case status == http.StatusTooManyRequests && !everOpened:
			// A first connection over the plan's connection limit will not fix itself.
			ending = refusal
		default:
			if wait, ok := refusal.Response.RetryAfter(); ok {
				if wait > maxUpgradeRetryAfter {
					ending = refusal
				} else {
					delay = wait + time.Duration(s.opt.random()*250*float64(time.Millisecond))
				}
			}
		}
	} else if strings.Contains(event.reason, "do_not_reconnect") {
		ending = &StreamClosedError{Code: event.code, Reason: event.reason}
	}
	if ending == nil && !s.opt.reconnect {
		ending = s.closedError(event, everOpened, 0)
	}
	if ending == nil {
		*closes++
		if !healthy {
			*failed++
		}
		limit := s.opt.maxAttempts
		if limit == 0 {
			limit = math.MaxInt
			if !everOpened {
				limit = firstConnectionAttempts
			}
		}
		if *failed >= limit {
			ending = s.closedError(event, everOpened, *failed)
		}
	}
	if ending != nil {
		return 0, ending
	}
	if delay < 0 {
		immediate := strings.HasSuffix(event.reason, ":reconnect_normally") || strings.HasPrefix(event.reason, "server_draining")
		if immediate && event.wasOpen {
			delay = time.Duration(s.opt.random() * 250 * float64(time.Millisecond))
		} else {
			delay = backoff(*closes, RetryConfig{InitialDelay: s.opt.initialDelay, MaxDelay: s.opt.maxDelay}, s.opt.random())
		}
	}
	return delay, nil
}

// closedError builds the error for a stream that will not reconnect. attempts is how many
// attempts in a row failed, or 0 when the count is not the reason.
func (s *Stream) closedError(event closeEvent, everOpened bool, attempts int) error {
	if event.refusal != nil {
		return event.refusal
	}
	detail := ""
	if event.cause != nil && event.cause.Error() != "" {
		detail = ": " + redact(event.cause.Error(), s.cfg.apiKey)
	}
	counted := fmt.Sprintf("%d attempts", attempts)
	if attempts == 1 {
		counted = "1 attempt"
	}
	if !everOpened {
		tried := ""
		if attempts > 0 {
			tried = " after " + counted
		}
		return &ConnectionError{
			Timeout: event.timedOut,
			message: fmt.Sprintf("therundown: could not open the stream%s%s. Check the API key and that the plan includes WebSocket access.", tried, detail),
			cause:   event.cause,
		}
	}
	closed := &StreamClosedError{Code: event.code, Reason: event.reason}
	if attempts > 0 {
		closed.message = fmt.Sprintf("therundown: the stream closed with code %d%s and could not be restored in %s%s", event.code, inParens(event.reason), counted, detail)
	}
	return closed
}
