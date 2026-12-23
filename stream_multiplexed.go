package therundown

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// The most events a play subscription can resume in one request.
const maxResumeEvents = 256

// A replay that does not complete this many times in a row is given up.
const maxResumeFailures = 2

// SubscriptionParams holds the filters and options of a subscription on the multiplexed stream.
// Each field notes the channels that read it. A channel ignores the rest.
type SubscriptionParams struct {
	// SportIDs keeps updates for these sports. All channels.
	SportIDs []int64
	// EventIDs keeps updates for these events. All channels. A plays snapshot needs it.
	EventIDs []string
	// MarketIDs keeps updates for these markets. Channels: markets and futures. On markets, a
	// pre-game ID also matches its in-play twin (1, 2, 3 also match 41, 42, 43) unless
	// IncludeLive is false.
	MarketIDs []int64
	// AffiliateIDs keeps updates from these sportsbooks. Channels: markets and futures.
	AffiliateIDs []int64
	// MainLine delivers main lines and leaves alternate lines out. Channels: markets and
	// futures.
	MainLine bool
	// IncludeLive set to false stops pre-game market IDs from also matching their in-play
	// twins. Channel: markets.
	IncludeLive *bool
	// ExcludeLiquidityOnly skips updates where the size changed and the price did not.
	// Channels: markets and futures.
	ExcludeLiquidityOnly bool
	// ExcludeAlternatesAffiliateIDs lists sportsbooks whose alternate-line updates are skipped
	// while that book has an open main line for the same market. Channel: markets.
	ExcludeAlternatesAffiliateIDs []int64
	// Snapshot asks for the current state before live updates start. All channels except
	// stats, which has no snapshot. It needs a bounded scope: EventIDs, or SportIDs with Date.
	Snapshot bool
	// Date is the day a snapshot covers when EventIDs is not given, formatted YYYY-MM-DD.
	// Channels: markets, scores and live.
	Date string
	// Offset is in minutes behind UTC, for Date: 300 is US Eastern standard time. Channels:
	// markets, scores and live.
	Offset *int64
	// ParticipantIDs keeps these participants in a snapshot. Channel: markets.
	ParticipantIDs []int64
	// ParticipantType keeps one participant type in a snapshot. Channel: markets.
	ParticipantType ParticipantType
	// HideNoMarkets leaves events with no matching markets out of a snapshot. Channel: markets.
	HideNoMarkets bool
	// EventStatus keeps events with these statuses in a snapshot. Channels: markets, scores and
	// live.
	EventStatus []string
	// ExcludeStatus leaves events with these statuses out of a snapshot. Channels: markets,
	// scores and live.
	ExcludeStatus []string
	// Limit is the most plays per event in a play snapshot, up to 500. Channels: plays and
	// live.
	Limit *int64
	// BeforeSequence returns plays before this sequence in a play snapshot. Channels: plays and
	// live.
	BeforeSequence *int64
	// AfterSequence returns plays after this sequence in a play snapshot. Channels: plays and
	// live.
	AfterSequence *int64
	// ResumePlays replays the plays missed since a known position: a map of event ID to the last
	// play sequence you processed. Channel: plays. It cannot be combined with Snapshot,
	// BeforeSequence or AfterSequence. Without EventIDs, these events are the subscription's
	// events. After a reconnect the stream fills this in by itself, and it gives up on a replay
	// that the server cannot send: see OnResumeFailed.
	ResumePlays map[string]int64
}

// wire returns the parameters as the API reads them. One that is not set is left out.
func (p *SubscriptionParams) wire() map[string]any {
	wire := map[string]any{
		"sport_ids":                        p.SportIDs,
		"event_ids":                        p.EventIDs,
		"market_ids":                       p.MarketIDs,
		"affiliate_ids":                    p.AffiliateIDs,
		"main_line":                        p.MainLine,
		"include_live":                     p.IncludeLive,
		"exclude_liquidity_only":           p.ExcludeLiquidityOnly,
		"exclude_alternates_affiliate_ids": p.ExcludeAlternatesAffiliateIDs,
		"snapshot":                         p.Snapshot,
		"date":                             p.Date,
		"participant_ids":                  p.ParticipantIDs,
		"participant_type":                 p.ParticipantType,
		"hide_no_markets":                  p.HideNoMarkets,
		"event_status":                     strings.Join(p.EventStatus, ","),
		"exclude_status":                   strings.Join(p.ExcludeStatus, ","),
		"limit":                            p.Limit,
		"before_sequence":                  p.BeforeSequence,
		"after_sequence":                   p.AfterSequence,
	}
	if p.Offset != nil {
		wire["offset"] = strconv.FormatInt(*p.Offset, 10)
	}
	if p.ResumePlays != nil {
		wire["resume"] = map[string]any{"plays": p.ResumePlays}
	}
	maps.DeleteFunc(wire, func(_ string, value any) bool {
		v := reflect.ValueOf(value)
		return v.IsZero() || v.Kind() == reflect.Slice && v.Len() == 0
	})
	return wire
}

// streamAction is a request the client sends on the multiplexed stream.
type streamAction struct {
	Action  string  `json:"action"`
	ID      string  `json:"id,omitempty"`
	Channel Channel `json:"channel,omitempty"`
	Params  any     `json:"params,omitempty"`
}

// A Subscription is one subscription on the multiplexed stream.
type Subscription struct {
	// ID is the subscription's id. Every frame for it carries this id.
	ID string
	// Channel is the channel subscribed to.
	Channel Channel

	stream *MultiplexedStream
}

// Unsubscribe ends the subscription. See MultiplexedStream.Unsubscribe.
func (s *Subscription) Unsubscribe() { s.stream.Unsubscribe(s.ID) }

// Snapshot asks for a fresh snapshot. It arrives in the stream as snapshot frames followed by
// a *SnapshotCompleteFrame. params may be nil.
func (s *Subscription) Snapshot(params *SubscriptionParams) error {
	return s.stream.Snapshot(s.ID, params)
}

// Resync asks for a fresh snapshot after a gap, while live updates continue. params may be nil.
func (s *Subscription) Resync(params *SubscriptionParams) error {
	return s.stream.Resync(s.ID, params)
}

// registration is what the stream knows about one subscription.
type registration struct {
	id      string
	channel Channel
	params  SubscriptionParams
	// answer receives the result of the first subscribe, once: answered says it is in.
	answer   chan error
	answered bool
	// lastSubSequence is the last sub_sequence seen, for gap detection.
	lastSubSequence int64
	// playCursors holds the last play sequence seen per event, for replay after a reconnect.
	playCursors map[string]int64
	// resuming holds the positions of the replay asked for on this connection, until it
	// completes or the connection ends. It is nil when no replay is under way.
	resuming map[string]int64
	// resumeFailures counts replays in a row that ended without completing or progressing.
	resumeFailures int
	// failure is a replay given up on, reported when the subscription is live again.
	failure *ResumeFailure
}

// played moves the play cursor of an event forward, never back.
func (r *registration) played(event string, sequence int64) {
	if event != "" && sequence > r.playCursors[event] {
		r.playCursors[event] = sequence
	}
}

// giveUpResume stops asking for a replay. A ResumePlays from the caller goes, and its events stay
// the filter. The positions go too, so that a later reconnect does not ask for the same replay.
func (r *registration) giveUpResume() {
	if r.params.ResumePlays != nil && len(r.params.EventIDs) == 0 {
		r.params.EventIDs = slices.Sorted(maps.Keys(r.params.ResumePlays))
	}
	r.params.ResumePlays = nil
	clear(r.playCursors)
	r.resuming, r.resumeFailures = nil, 0
}

// settle gives a waiting Subscribe its result.
func (r *registration) settle(err error) {
	if !r.answered {
		r.answered = true
		r.answer <- err
	}
}

// A MultiplexedStream is the multiplexed stream (/api/v2/ws): several subscriptions over one
// connection, with snapshots. Open it with client.Stream.Multiplexed.
//
// After a reconnect the stream subscribes again by itself. A plays subscription resumes from the
// last play it delivered for each of its events. When the server cannot replay the plays it
// missed, the stream gives up on that replay and calls the function set with OnResumeFailed once
// the subscription is live again.
//
// A MultiplexedStream is safe for use by several goroutines.
type MultiplexedStream struct {
	stream *Stream

	mu sync.Mutex
	// conn is the newest connection, which may have ended. Writing on it then fails.
	conn *websocket.Conn
	// subscriptions is nil once the stream has ended.
	subscriptions map[string]*registration
	// order keeps the ids in the order they were subscribed, so a reconnect repeats it.
	order       []string
	nextID      int
	lastDeltaID string
}

// Multiplexed opens the multiplexed stream (/api/v2/ws), which carries markets, scores, plays,
// stats, live and futures subscriptions over one connection, with snapshots. WebSocket access
// needs a plan that includes it.
//
// Multiplexed returns once the stream is connected. ctx bounds that wait and nothing after it:
// to end the stream, call Close.
//
//	stream, err := client.Stream.Multiplexed(ctx)
//	if err != nil {
//		return err
//	}
//	defer stream.Close()
//	_, err = stream.Subscribe(ctx, therundown.ChannelMarkets, &therundown.SubscriptionParams{
//		SportIDs: []int64{4},
//		Date:     time.Now().Format(time.DateOnly),
//		Snapshot: true,
//	})
//	if err != nil {
//		return err
//	}
//	for message, err := range stream.Messages(ctx) {
//		if err != nil {
//			return err
//		}
//		switch m := message.(type) {
//		case *therundown.EventsSnapshotFrame:
//			fmt.Println(len(m.Data.GetEvents()), "events")
//		case *therundown.MarketPriceDelta:
//			shown := m.Data.GetPrice()
//			if m.Data.GetClosedAt() != "" {
//				shown = "closed" // a closed line keeps its last price
//			}
//			fmt.Println(m.Data.GetLine(), shown)
//		}
//	}
func (s *StreamService) Multiplexed(ctx context.Context, opts ...StreamOption) (*MultiplexedStream, error) {
	m := &MultiplexedStream{subscriptions: map[string]*registration{}, nextID: 1}
	if _, err := s.open(ctx, "/api/v2/ws", query{}, false, m, opts); err != nil {
		return nil, err
	}
	return m, nil
}

// Next returns the next message. It waits until one arrives, ctx is done, or the stream ends.
// See Stream.Next for the errors.
func (m *MultiplexedStream) Next(ctx context.Context) (StreamMessage, error) {
	return m.stream.Next(ctx)
}

// Messages returns an iterator over the messages of the stream, for a range loop. See
// Stream.Messages.
func (m *MultiplexedStream) Messages(ctx context.Context) iter.Seq2[StreamMessage, error] {
	return m.stream.Messages(ctx)
}

// Close closes the stream for good. See Stream.Close.
func (m *MultiplexedStream) Close() error { return m.stream.Close() }

// State returns where the stream is in its life.
func (m *MultiplexedStream) State() StreamState { return m.stream.State() }

// LastDeltaID returns the newest market delta position the stream has seen on any message, such
// as a delta, snapshot_complete or resume_complete. It is only a recent position in the feed and
// can be past changes you have not received, so do not resume client.Markets.Delta from it. Keep
// your own checkpoint: https://docs.therundown.io/api-reference/v2/websocket#catch-up-on-every-change
func (m *MultiplexedStream) LastDeltaID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastDeltaID
}

// SubscriptionIDs returns the ids of the current subscriptions, in the order they were made.
func (m *MultiplexedStream) SubscriptionIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.order)
}

// Subscribe subscribes to a channel under an id the stream makes up, such as markets-1. It
// returns when the server accepts.
//
// It returns a *StreamActionError when the server refuses, for example because the plan lacks
// the channel, or when no answer arrives in time (see WithSubscribeTimeout). params may be
// nil. Set Snapshot in params to receive the current state first.
func (m *MultiplexedStream) Subscribe(ctx context.Context, channel Channel, params *SubscriptionParams) (*Subscription, error) {
	return m.subscribe(ctx, "", channel, params)
}

// SubscribeWithID is Subscribe with an id you choose. Every frame for the subscription carries
// the id.
func (m *MultiplexedStream) SubscribeWithID(ctx context.Context, id string, channel Channel, params *SubscriptionParams) (*Subscription, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: id must not be empty", ErrInvalidArgument)
	}
	return m.subscribe(ctx, id, channel, params)
}

var channels = []Channel{ChannelMarkets, ChannelScores, ChannelPlays, ChannelStats, ChannelLive, ChannelFutures}

func (m *MultiplexedStream) subscribe(ctx context.Context, id string, channel Channel, params *SubscriptionParams) (*Subscription, error) {
	if !slices.Contains(channels, channel) {
		return nil, fmt.Errorf("%w: channel must be one of markets, scores, plays, stats, live, futures", ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	registered, err := m.register(id, channel, params)
	if err != nil {
		return nil, err
	}
	timeout := m.stream.opt.subscribeTimeout
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err = <-registered.answer:
	case <-ctx.Done():
		err = m.abandon(registered, ctx.Err())
	case <-timer.C:
		err = m.abandon(registered, &StreamActionError{ID: registered.id, Message: fmt.Sprintf("the server did not answer the subscribe within %s", timeout)})
	}
	if err != nil {
		return nil, err
	}
	return &Subscription{ID: registered.id, Channel: channel, stream: m}, nil
}

// register records a subscription, under a made-up id when id is empty, and sends it.
func (m *MultiplexedStream) register(id string, channel Channel, params *SubscriptionParams) (*registration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.subscriptions == nil {
		return nil, m.stream.err
	}
	if m.subscriptions[id] != nil {
		return nil, &StreamActionError{ID: id, Code: "duplicate_id", Message: fmt.Sprintf("a subscription with id %q already exists", id)}
	}
	for id == "" || m.subscriptions[id] != nil {
		id = fmt.Sprintf("%s-%d", channel, m.nextID)
		m.nextID++
	}
	registered := &registration{id: id, channel: channel, answer: make(chan error, 1), playCursors: map[string]int64{}}
	if params != nil {
		registered.params = *params
	}
	m.subscriptions[id] = registered
	m.order = append(m.order, id)
	m.sendSubscribeLocked(registered, false)
	return registered, nil
}

// abandon drops a subscription whose answer did not come in time. If the answer came after
// all, it is returned instead of reason.
func (m *MultiplexedStream) abandon(registered *registration, reason error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !registered.answered {
		// The server may have taken the subscribe without answering, so take it back.
		m.cancelLocked(registered, reason)
	}
	return <-registered.answer
}

// Unsubscribe ends a subscription. It does nothing when the id is not subscribed.
//
// It cannot fail, so it returns nothing: the subscription ends here at once, also while the
// stream is reconnecting, and it is not subscribed again. The server confirms with an
// *UnsubscribedFrame when the stream is connected.
func (m *MultiplexedStream) Unsubscribe(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if registered := m.subscriptions[id]; registered != nil {
		m.cancelLocked(registered, &StreamActionError{ID: id, Message: "the subscription was cancelled"})
	}
}

// Snapshot asks for a fresh snapshot of a subscription. The answer arrives in the stream as
// snapshot frames followed by a *SnapshotCompleteFrame, or as a *SnapshotErrorFrame.
//
// params overrides the filters for this snapshot alone and may be nil. The live filters stay
// as subscribed. Snapshot returns a *StreamActionError when the id is not subscribed or the
// stream is not connected.
func (m *MultiplexedStream) Snapshot(id string, params *SubscriptionParams) error {
	return m.action("snapshot", id, params)
}

// Resync asks for a fresh snapshot after a suspected gap, while live updates continue. The
// answer ends with a *ResyncAckFrame. Plans limit how often this may be called. params may be
// nil.
//
// Resync returns a *StreamActionError when the id is not subscribed or the stream is not
// connected.
func (m *MultiplexedStream) Resync(id string, params *SubscriptionParams) error {
	return m.action("resync", id, params)
}

// RequestUsage asks for a usage message now. The server allows one request every 5 seconds.
// It returns a *StreamActionError when the stream is not connected.
func (m *MultiplexedStream) RequestUsage() error {
	return m.action("usage", "", nil)
}

// action sends a request about one subscription, or about the connection for "usage".
func (m *MultiplexedStream) action(action, id string, params *SubscriptionParams) error {
	m.mu.Lock()
	conn, known := m.conn, m.subscriptions[id] != nil
	m.mu.Unlock()
	if !known && action != "usage" {
		return &StreamActionError{ID: id, Code: "not_found", Message: fmt.Sprintf("there is no subscription with id %q", id)}
	}
	request := streamAction{Action: action, ID: id}
	if params != nil {
		request.Params = params.wire()
	}
	if send(conn, request) != nil {
		return &StreamActionError{ID: id, Message: "the stream is not connected"}
	}
	return nil
}

// send writes an action on a connection.
func send(conn *websocket.Conn, action streamAction) error {
	data, _ := json.Marshal(action) // Text, numbers and lists of them: this cannot fail.
	ctx, cancel := context.WithTimeout(context.Background(), streamWriteTimeout)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, data)
}

// cancelLocked ends a subscription here and on the server.
func (m *MultiplexedStream) cancelLocked(registered *registration, reason error) {
	m.removeLocked(registered, reason)
	send(m.conn, streamAction{Action: "unsubscribe", ID: registered.id})
}

// removeLocked forgets a subscription. A Subscribe that still waits for its answer gets reason.
func (m *MultiplexedStream) removeLocked(registered *registration, reason error) {
	delete(m.subscriptions, registered.id)
	m.order = slices.DeleteFunc(m.order, func(id string) bool { return id == registered.id })
	registered.settle(reason)
}

// sendSubscribeLocked sends the subscribe for a subscription. When that fails, the connection
// has ended and the next one repeats it.
func (m *MultiplexedStream) sendSubscribeLocked(registered *registration, afterReconnect bool) {
	params := registered.params
	events := params.EventIDs
	if len(events) == 0 {
		// Without EventIDs, the events of the caller's ResumePlays are the subscription's.
		events = slices.Sorted(maps.Keys(params.ResumePlays))
	}
	// A replay needs a position for every subscribed event: for each, the later of the one the
	// caller passed and the last play delivered, so that a replay cut short resumes from where it
	// got to. Before any play, the caller's own parameters go as they are.
	position := func(event string) int64 {
		return max(registered.playCursors[event], registered.params.ResumePlays[event])
	}
	unknown := func(event string) bool { return position(event) == 0 }
	if afterReconnect && registered.channel == ChannelPlays && len(registered.playCursors) > 0 &&
		len(events) > 0 && len(events) <= maxResumeEvents && !slices.ContainsFunc(events, unknown) {
		params.Snapshot, params.BeforeSequence, params.AfterSequence = false, nil, nil
		params.ResumePlays = map[string]int64{}
		for _, event := range events {
			params.ResumePlays[event] = position(event)
		}
	}
	registered.resuming = nil
	if registered.channel == ChannelPlays && params.ResumePlays != nil {
		registered.resuming = maps.Clone(params.ResumePlays)
	}
	registered.lastSubSequence = 0
	send(m.conn, streamAction{Action: "subscribe", ID: registered.id, Channel: registered.channel, Params: params.wire()})
}

// onConnected subscribes again on a new connection.
func (m *MultiplexedStream) onConnected(conn *websocket.Conn, reconnected bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.conn = conn
	for _, id := range m.order {
		m.sendSubscribeLocked(m.subscriptions[id], reconnected)
	}
}

// onDisconnected counts a failed replay against every plays subscription whose replay was under
// way, and gives up on a replay that failed too often. A close the server plans says nothing
// about a replay. Any other end counts: the close names no subscription, and its reason
// (resume_failed:reconnect_and_retry) does not always reach the client. The failure is reported
// once the subscription is live again, so that a catch-up from REST misses nothing that the new
// subscription does not deliver.
func (m *MultiplexedStream) onDisconnected(reason string) {
	planned := strings.HasSuffix(reason, ":reconnect_normally") ||
		strings.HasPrefix(reason, "server_draining") || strings.HasPrefix(reason, "server_shutdown")
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range m.order {
		registered := m.subscriptions[id]
		cursors := registered.resuming
		if cursors == nil {
			continue
		}
		// The replay ended with the connection, so an attempt that does not connect cannot count.
		registered.resuming = nil
		if planned {
			continue
		}
		// A replay that delivered plays made progress, and the next one starts from there.
		progressed := false
		for event, sequence := range cursors {
			progressed = progressed || registered.playCursors[event] > sequence
		}
		if progressed {
			registered.resumeFailures = 0
		} else {
			registered.resumeFailures++
		}
		if registered.resumeFailures >= maxResumeFailures {
			registered.giveUpResume()
			registered.failure = &ResumeFailure{ID: id, Cursors: cursors}
		}
	}
}

// onEnded fails the subscribes still waiting when the stream ends.
func (m *MultiplexedStream) onEnded(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, registered := range m.subscriptions {
		if err == ErrStreamClosed {
			registered.settle(&StreamActionError{ID: id, Message: "the stream was closed"})
		} else {
			registered.settle(err)
		}
	}
	m.subscriptions, m.order = nil, nil
}

// onFrame follows the subscriptions through the frames the server sends.
func (m *MultiplexedStream) onFrame(head *frameHead, message StreamMessage) {
	gap, failure := m.follow(head, message)
	if gap != nil && m.stream.opt.onGap != nil {
		m.stream.opt.onGap(*gap)
	}
	if failure != nil && m.stream.opt.onResumeFailed != nil {
		m.stream.opt.onResumeFailed(*failure)
	}
}

// follow keeps the books for one frame. It returns the gap when updates were missed, and a
// given-up replay to report once its subscription is live again.
func (m *MultiplexedStream) follow(head *frameHead, message StreamMessage) (*StreamGap, *ResumeFailure) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if id := string(head.DeltaLastID); id != "" {
		m.lastDeltaID = id
	}
	registered := m.subscriptions[head.ID]
	if registered == nil {
		return nil, nil
	}
	switch head.kind {
	case "delta":
		if play, ok := message.(*PlayDelta); ok {
			registered.played(play.Data.GetEventID(), play.Data.GetSequence())
		}
		if head.SubSequence > 0 {
			last := registered.lastSubSequence
			registered.lastSubSequence = head.SubSequence
			if last > 0 && head.SubSequence != last+1 {
				return &StreamGap{ID: registered.id, Expected: last + 1, Received: head.SubSequence}, nil
			}
		}
	case "subscribed":
		registered.settle(nil)
		failure := registered.failure
		registered.failure = nil
		return nil, failure
	case "error":
		// An error about a subscription the server has accepted does not end it.
		if !registered.answered {
			m.removeLocked(registered, &StreamActionError{ID: registered.id, Code: head.Code, Message: cmp.Or(head.Message, "the subscription was refused")})
		}
	case "unsubscribed":
		// The server removed it, for example after a failed first snapshot.
		m.removeLocked(registered, &StreamActionError{ID: registered.id, Message: cmp.Or(head.Message, "the server removed the subscription")})
	case "resume_complete":
		registered.resuming, registered.resumeFailures = nil, 0
		for event, sequence := range head.Cursors {
			registered.played(event, sequence)
		}
	}
	return nil, nil
}
