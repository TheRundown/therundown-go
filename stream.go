package therundown

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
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

// A ResumeFailure reports a plays subscription whose missed plays the server could not replay.
// See OnResumeFailed.
type ResumeFailure struct {
	// ID is the subscription.
	ID string
	// Cursors holds the last play sequence per event that the replay started from.
	Cursors map[string]int64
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
	delays           RetryConfig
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
	onResumeFailed   func(ResumeFailure)
	// random returns a value in [0, 1) for jitter. It is a field so tests can replace it.
	random func() float64
	optionError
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
		c.check(min(reconnect.InitialDelay, reconnect.MaxDelay, time.Duration(reconnect.MaxAttempts)) >= 0, "reconnect settings must not be negative")
		c.reconnect = true
		c.delays.InitialDelay = cmp.Or(reconnect.InitialDelay, c.delays.InitialDelay)
		c.delays.MaxDelay = cmp.Or(reconnect.MaxDelay, c.delays.MaxDelay)
		c.maxAttempts = cmp.Or(reconnect.MaxAttempts, c.maxAttempts)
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
		c.check(timeout >= 0, "the heartbeat timeout must not be negative")
		if timeout == 0 {
			timeout = math.MaxInt64
		}
		c.heartbeatTimeout = timeout
	}
}

// WithConnectTimeout sets the time allowed for each connection attempt. The default is 15
// seconds.
func WithConnectTimeout(timeout time.Duration) StreamOption {
	return func(c *streamConfig) {
		c.check(timeout > 0, "the connect timeout must be positive")
		c.connectTimeout = timeout
	}
}

// WithStreamBuffer sets how many messages may wait to be read before the stream stops with an
// error that matches ErrStreamBufferOverflow. The default is 65536.
func WithStreamBuffer(messages int) StreamOption {
	return func(c *streamConfig) {
		c.check(messages > 0, "the stream buffer must be positive")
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
		c.check(interval >= 0 && interval%time.Second == 0, "the usage interval must be a whole number of seconds, or 0 for off")
		c.usage = &interval
	}
}

// WithSubscribeTimeout sets how long Subscribe waits for the server's answer on the multiplexed
// stream. When the time runs out the subscription is dropped and Subscribe returns an error.
// The default is 30 seconds.
func WithSubscribeTimeout(timeout time.Duration) StreamOption {
	return func(c *streamConfig) {
		c.check(timeout > 0, "the subscribe timeout must be positive")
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

// OnResumeFailed sets a function to call when the plays that a plays subscription on the
// multiplexed stream missed could not be replayed: twice in a row the connection ended before
// the subscription's resume_complete, with no replayed play. The server closes such a connection
// with resume_failed:reconnect_and_retry, but that reason does not always arrive, so any end
// counts except the closes the server plans (server_draining, server_shutdown,
// ...:reconnect_normally). The stream then subscribes it again without ResumePlays, with its
// events in EventIDs, and calls the function once that subscribe's subscribed arrives. Plays after Cursors may be missing: read
// them then, as https://docs.therundown.io/api-reference/v2/websocket#when-a-plays-resume-fails
// describes. The function runs on the stream's own goroutine, so it must not block.
func OnResumeFailed(fn func(ResumeFailure)) StreamOption {
	return func(c *streamConfig) { c.onResumeFailed = fn }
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
// The stream delivers *MarketPriceMessage, *UsageMessage, *StreamErrorFrame, *ResyncHintMessage
// and, when asked for, *HeartbeatMessage.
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
//			shown := price.Data.GetPrice()
//			if price.Data.GetClosedAt() != "" {
//				shown = "closed" // a closed line keeps its last price
//			}
//			fmt.Println(price.Data.GetEventID(), price.Data.GetLine(), shown)
//		}
//	}
func (s *StreamService) Markets(ctx context.Context, params *MarketsStreamParams, opts ...StreamOption) (*Stream, error) {
	if params == nil {
		params = &MarketsStreamParams{}
	}
	var q query
	q.ints("sport_ids", params.SportIDs)
	addCSV(&q, "event_ids", params.EventIDs)
	q.ints("market_ids", params.MarketIDs)
	q.ints("affiliate_ids", params.AffiliateIDs)
	q.flagTrue("main_line", params.MainLine)
	q.boolean("include_live", params.IncludeLive)
	q.flagTrue("exclude_liquidity_only", params.ExcludeLiquidityOnly)
	q.ints("exclude_alternates_affiliate_ids", params.ExcludeAlternatesAffiliateIDs)
	return s.open(ctx, "/api/v2/ws/markets", q, false, nil, opts)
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
	addCSV(&q, "event_ids", params.EventIDs)
	q.str("date", params.Date)
	if params.V2Prices != nil && !*params.V2Prices {
		q.add("v2_prices", "0")
	}
	return s.open(ctx, "/api/v1/ws", q, true, nil, opts)
}

// open connects a stream and waits until it is open, has failed, or ctx is done. v1 marks the
// legacy stream, and mux is the multiplexed stream that runs on it, or nil.
func (s *StreamService) open(ctx context.Context, path string, q query, v1 bool, mux *MultiplexedStream, opts []StreamOption) (*Stream, error) {
	stream, err := newStream(ctx, s.client, path, q, opts)
	if err != nil {
		return nil, err
	}
	stream.v1, stream.mux = v1, mux
	if mux != nil {
		mux.stream = stream
	}
	go stream.run()
	select {
	case <-stream.opened:
	case <-stream.ctx.Done():
		// The stream may have opened and failed at once; then the error waits in Next.
		select {
		case <-stream.opened:
		default:
			return nil, stream.err
		}
	case <-ctx.Done():
		stream.Close()
		return nil, ctx.Err()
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
	v1 bool
	// mux is the multiplexed stream that runs on this one, or nil.
	mux *MultiplexedStream

	// ctx ends when the stream ends for good.
	ctx    context.Context
	cancel context.CancelFunc
	// opened is closed when the first connection opens.
	opened chan struct{}
	// finished is closed when the stream's goroutine has returned.
	finished chan struct{}
	// wake holds a token when a message is waiting.
	wake chan struct{}

	// These three belong to the stream's goroutine. closes counts the closes in a row since the
	// last healthy connection and sets the wait. failed counts the attempts in a row that did not
	// give a healthy connection.
	everOpened     bool
	closes, failed int

	mu    sync.Mutex
	state StreamState
	conn  *websocket.Conn
	queue []StreamMessage
	// err is why the stream ended. It is nil until then.
	err error
}

func newStream(ctx context.Context, client *Client, path string, q query, opts []StreamOption) (*Stream, error) {
	cfg := client.t.cfg
	if cfg.err != nil {
		return nil, cfg.err
	}
	opt := streamConfig{
		reconnect:        true,
		delays:           RetryConfig{InitialDelay: defaultReconnectInitial, MaxDelay: defaultReconnectMax},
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stream := &Stream{
		cfg:      cfg,
		opt:      opt,
		path:     path,
		query:    q,
		opened:   make(chan struct{}),
		finished: make(chan struct{}),
		wake:     make(chan struct{}, 1),
		state:    StreamConnecting,
	}
	stream.ctx, stream.cancel = context.WithCancel(context.Background())
	return stream, nil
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
			if len(s.queue) > 0 {
				s.signal()
			}
			s.mu.Unlock()
			return message, nil
		}
		err := s.err
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
		case <-s.wake:
		case <-s.ctx.Done():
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
	if conn := s.end(ErrStreamClosed); conn != nil {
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

// fail ends the stream with an error. Messages already received can still be read first.
func (s *Stream) fail(err error) {
	if conn := s.end(err); conn != nil {
		conn.CloseNow()
	}
}

// end marks the stream as ended and returns the connection to close, if any. It does nothing
// when the stream has ended before.
func (s *Stream) end(err error) *websocket.Conn {
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return nil
	}
	conn := s.conn
	s.state, s.conn, s.err = StreamClosed, nil, err
	if err == ErrStreamClosed {
		s.queue = nil
	}
	s.cancel()
	s.mu.Unlock()
	if s.mux != nil {
		s.mux.onEnded(err)
	}
	return conn
}

func (s *Stream) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// A closeEvent describes how one connection, or one attempt at one, ended.
type closeEvent struct {
	code   int
	reason string
	// healthy is true when the connection opened and lasted.
	healthy bool
	// refusal is set when the API answered the connection attempt with an error status.
	refusal *APIError
	// cause says what else went wrong, for the message of a later error.
	cause error
}

// run connects, reads, and reconnects until the stream ends.
func (s *Stream) run() {
	defer close(s.finished)
	for s.ctx.Err() == nil {
		event := s.session()
		delay, ending := s.afterClose(event)
		s.mu.Lock()
		ended := s.err != nil
		if !ended && ending == nil {
			s.state = StreamReconnecting
		}
		s.mu.Unlock()
		if ended {
			return
		}
		if ending == nil && s.mux != nil {
			s.mux.onDisconnected(event.reason)
		}
		if s.opt.onClose != nil {
			s.opt.onClose(StreamCloseInfo{Code: event.code, Reason: event.reason, WillReconnect: ending == nil, RetryIn: delay})
		}
		if ending != nil {
			s.fail(ending)
			return
		}
		sleep(s.ctx, delay)
	}
}

// session makes one connection and reads it until it ends.
func (s *Stream) session() closeEvent {
	conn, event := s.dial()
	if conn == nil {
		return event
	}
	defer conn.CloseNow()
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		conn.Close(websocket.StatusNormalClosure, "")
		return event
	}
	s.state, s.conn = StreamOpen, conn
	s.mu.Unlock()
	openedAt := time.Now()
	reconnected := s.everOpened
	s.everOpened = true

	if s.mux != nil {
		s.mux.onConnected(conn, reconnected)
	}
	if !reconnected {
		close(s.opened)
	}
	if s.opt.onOpen != nil {
		s.opt.onOpen(reconnected)
	}

	event = s.read(conn)
	event.healthy = time.Since(openedAt) >= s.opt.stableAfter
	s.mu.Lock()
	s.conn = nil
	s.mu.Unlock()
	return event
}

// dial makes one connection attempt.
func (s *Stream) dial() (*websocket.Conn, closeEvent) {
	ctx, cancel := context.WithTimeout(s.ctx, s.opt.connectTimeout)
	defer cancel()
	header := http.Header{}
	s.cfg.setHeaders(header)
	conn, res, err := websocket.Dial(ctx, s.cfg.url(s.path, s.query), &websocket.DialOptions{
		HTTPClient: s.cfg.httpClient,
		HTTPHeader: header,
	})
	if err == nil {
		// A snapshot can be large, so the library's 32 KiB limit per message is lifted.
		conn.SetReadLimit(-1)
		return conn, closeEvent{}
	}
	event := closeEvent{code: int(websocket.StatusAbnormalClosure)}
	switch {
	case res != nil && res.StatusCode != http.StatusSwitchingProtocols:
		// The API answered the request with an error instead of opening the stream.
		body, _ := io.ReadAll(res.Body)
		response := &Response{StatusCode: res.StatusCode, Header: safeHeader(res.Header, &s.cfg), Body: body}
		event.refusal = s.cfg.apiError(response, http.MethodGet, s.path)
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		event.reason = "connect_timeout"
		event.cause = fmt.Errorf("the stream did not connect within %s", s.opt.connectTimeout)
	default:
		event.cause = errors.New(redact(withoutURL(err).Error(), s.cfg.apiKey))
	}
	return nil, event
}

// read delivers the messages of one connection until it ends.
func (s *Stream) read(conn *websocket.Conn) closeEvent {
	// The context is not the stream's own: Close ends the connection with a close handshake,
	// which the read must stay alive to see.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watchdog := time.AfterFunc(s.opt.heartbeatTimeout, cancel)
	defer watchdog.Stop()
	for {
		kind, data, err := conn.Read(ctx)
		if err != nil {
			event := closeEvent{code: int(websocket.StatusAbnormalClosure)}
			var closeErr websocket.CloseError
			switch {
			case ctx.Err() != nil:
				event.reason = "heartbeat_timeout"
				event.cause = fmt.Errorf("no message arrived for %s, so the connection was dropped", s.opt.heartbeatTimeout)
			case errors.As(err, &closeErr):
				event.code, event.reason = int(closeErr.Code), closeErr.Reason
			default:
				event.cause = errors.New(redact(err.Error(), s.cfg.apiKey))
			}
			return event
		}
		watchdog.Reset(s.opt.heartbeatTimeout)
		if kind == websocket.MessageText {
			s.deliver(data)
		}
	}
}

// deliver turns a frame into a message and queues it.
func (s *Stream) deliver(data []byte) {
	head, message := decodeFrame(data, s.v1)
	if message == nil {
		return
	}
	if s.mux != nil {
		s.mux.onFrame(head, message)
	}
	if _, heartbeat := message.(*HeartbeatMessage); heartbeat && !s.opt.heartbeats {
		return
	}
	s.mu.Lock()
	full := len(s.queue) >= s.opt.buffer
	if !full && s.err == nil {
		s.queue = append(s.queue, message)
	}
	s.mu.Unlock()
	if full {
		s.fail(fmt.Errorf("%w: more than %d messages were waiting to be read", ErrStreamBufferOverflow, s.opt.buffer))
	}
	s.signal()
}

// afterClose decides what follows the end of a connection: the wait before the next attempt,
// or the error that ends the stream.
func (s *Stream) afterClose(event closeEvent) (time.Duration, error) {
	if event.healthy {
		// The loss of a healthy connection starts a new count.
		s.closes, s.failed = 0, 0
	} else {
		s.failed++
	}
	s.closes++

	var wait time.Duration
	var asked bool
	if refusal := event.refusal; refusal != nil {
		status := refusal.StatusCode
		wait, asked = refusal.Response.RetryAfter()
		switch {
		case status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests,
			refusal.LimitType == RateLimitDaily,
			refusal.LimitType == RateLimitMonthly,
			// A first connection over the plan's connection limit will not fix itself.
			status == http.StatusTooManyRequests && !s.everOpened,
			asked && wait > maxUpgradeRetryAfter:
			return 0, refusal
		}
	} else if strings.Contains(event.reason, "do_not_reconnect") {
		return 0, &StreamClosedError{Code: event.code, Reason: event.reason}
	}

	limit := s.opt.maxAttempts
	if limit == 0 && !s.everOpened {
		limit = firstConnectionAttempts
	}
	switch {
	case !s.opt.reconnect:
		return 0, s.closedError(event, 0)
	case limit > 0 && s.failed >= limit:
		return 0, s.closedError(event, s.failed)
	case asked:
		return wait + jitter(s.opt.random()), nil
	case strings.HasSuffix(event.reason, ":reconnect_normally"), strings.HasPrefix(event.reason, "server_draining"):
		return jitter(s.opt.random()), nil
	}
	return backoff(s.closes, s.opt.delays, s.opt.random()), nil
}

// closedError builds the error for a stream that will not reconnect. attempts is how many
// attempts in a row failed, or 0 when the count is not the reason.
func (s *Stream) closedError(event closeEvent, attempts int) error {
	if event.refusal != nil {
		return event.refusal
	}
	detail := ""
	if event.cause != nil {
		detail = ": " + event.cause.Error()
	}
	counted := fmt.Sprintf("%d attempts", attempts)
	if attempts == 1 {
		counted = "1 attempt"
	}
	if !s.everOpened {
		tried := ""
		if attempts > 0 {
			tried = " after " + counted
		}
		return &ConnectionError{
			Timeout: event.reason == "connect_timeout",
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
