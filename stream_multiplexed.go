package therundown

import (
	"context"
	"fmt"
	"iter"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// The most events a play subscription can resume in one request.
const maxResumeEvents = 256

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
	// Offset is the UTC offset in minutes for Date. Channels: markets, scores and live.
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
	// ResumePlays replays the plays missed since a known position, without loss: a map of event
	// ID to the last play sequence you processed. Channel: plays. It cannot be combined with
	// Snapshot, BeforeSequence or AfterSequence. After a reconnect the stream fills this in by
	// itself.
	ResumePlays map[string]int64
}

// subscriptionWire is SubscriptionParams as the API reads it.
type subscriptionWire struct {
	SportIDs        []int64     `json:"sport_ids,omitempty"`
	EventIDs        []string    `json:"event_ids,omitempty"`
	MarketIDs       []int64     `json:"market_ids,omitempty"`
	AffiliateIDs    []int64     `json:"affiliate_ids,omitempty"`
	MainLine        bool        `json:"main_line,omitempty"`
	IncludeLive     *bool       `json:"include_live,omitempty"`
	LiquidityOnly   bool        `json:"exclude_liquidity_only,omitempty"`
	ExcludeAlts     []int64     `json:"exclude_alternates_affiliate_ids,omitempty"`
	Snapshot        bool        `json:"snapshot,omitempty"`
	Date            string      `json:"date,omitempty"`
	Offset          string      `json:"offset,omitempty"`
	ParticipantIDs  []int64     `json:"participant_ids,omitempty"`
	ParticipantType string      `json:"participant_type,omitempty"`
	HideNoMarkets   bool        `json:"hide_no_markets,omitempty"`
	EventStatus     string      `json:"event_status,omitempty"`
	ExcludeStatus   string      `json:"exclude_status,omitempty"`
	Limit           *int64      `json:"limit,omitempty"`
	BeforeSequence  *int64      `json:"before_sequence,omitempty"`
	AfterSequence   *int64      `json:"after_sequence,omitempty"`
	Resume          *resumeWire `json:"resume,omitempty"`
}

type resumeWire struct {
	Plays map[string]int64 `json:"plays"`
}

func (p *SubscriptionParams) wire() *subscriptionWire {
	out := &subscriptionWire{
		SportIDs:        p.SportIDs,
		EventIDs:        p.EventIDs,
		MarketIDs:       p.MarketIDs,
		AffiliateIDs:    p.AffiliateIDs,
		MainLine:        p.MainLine,
		IncludeLive:     p.IncludeLive,
		LiquidityOnly:   p.ExcludeLiquidityOnly,
		ExcludeAlts:     p.ExcludeAlternatesAffiliateIDs,
		Snapshot:        p.Snapshot,
		Date:            p.Date,
		ParticipantIDs:  p.ParticipantIDs,
		ParticipantType: string(p.ParticipantType),
		HideNoMarkets:   p.HideNoMarkets,
		EventStatus:     strings.Join(p.EventStatus, ","),
		ExcludeStatus:   strings.Join(p.ExcludeStatus, ","),
		Limit:           p.Limit,
		BeforeSequence:  p.BeforeSequence,
		AfterSequence:   p.AfterSequence,
	}
	if p.Offset != nil {
		out.Offset = strconv.FormatInt(*p.Offset, 10)
	}
	if p.ResumePlays != nil {
		out.Resume = &resumeWire{Plays: p.ResumePlays}
	}
	return out
}

// streamAction is a request the client sends on the multiplexed stream.
type streamAction struct {
	Action  string            `json:"action"`
	ID      string            `json:"id,omitempty"`
	Channel Channel           `json:"channel,omitempty"`
	Params  *subscriptionWire `json:"params,omitempty"`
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
	// answer receives the result of the first subscribe. It is nil once that result is in.
	answer chan subscribeResult
	// sentOn is the number of the connection the subscribe was last sent on.
	sentOn uint64
	// lastSubSequence is the last sub_sequence seen, for gap detection.
	lastSubSequence int64
	// playCursors holds the last play sequence seen per event, for replay after a reconnect.
	playCursors map[string]int64
}

type subscribeResult struct {
	subscription *Subscription
	err          error
}

// A MultiplexedStream is the multiplexed stream (/api/v2/ws): several subscriptions over one
// connection, with snapshots. Open it with client.Stream.Multiplexed.
//
// After a reconnect the stream subscribes again by itself. A plays subscription with EventIDs
// resumes from the last play it delivered, so no play is lost.
//
// A MultiplexedStream is safe for use by several goroutines.
type MultiplexedStream struct {
	stream           *Stream
	subscribeTimeout time.Duration
	onGap            func(StreamGap)

	mu            sync.Mutex
	subscriptions map[string]*registration
	// order keeps the ids in the order they were subscribed, so a reconnect repeats it.
	order       []string
	nextID      int
	lastDeltaID string
	ended       bool
	endErr      error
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
//			fmt.Println(m.Data.GetLine(), m.Data.GetPrice())
//		}
//	}
func (s *StreamService) Multiplexed(ctx context.Context, opts ...StreamOption) (*MultiplexedStream, error) {
	stream, err := newStream(s.client, "/api/v2/ws", query{}, false, opts)
	if err != nil {
		return nil, err
	}
	m := &MultiplexedStream{
		stream:           stream,
		subscribeTimeout: stream.opt.subscribeTimeout,
		onGap:            stream.opt.onGap,
		subscriptions:    map[string]*registration{},
		nextID:           1,
	}
	stream.hooks = streamHooks{connected: m.onConnected, frame: m.onFrame, ended: m.onEnded}
	if err := stream.start(ctx); err != nil {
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

// LastDeltaID returns the newest position in the market delta feed that the stream has seen,
// or "" before the first one. After a reconnect, pass it to client.Markets.Delta to fetch the
// price changes you missed.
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
	return m.subscribe(ctx, "", false, channel, params)
}

// SubscribeWithID is Subscribe with an id you choose. Every frame for the subscription carries
// the id.
func (m *MultiplexedStream) SubscribeWithID(ctx context.Context, id string, channel Channel, params *SubscriptionParams) (*Subscription, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: id must not be empty", ErrInvalidArgument)
	}
	return m.subscribe(ctx, id, true, channel, params)
}

var channels = []Channel{ChannelMarkets, ChannelScores, ChannelPlays, ChannelStats, ChannelLive, ChannelFutures}

func (m *MultiplexedStream) subscribe(ctx context.Context, id string, named bool, channel Channel, params *SubscriptionParams) (*Subscription, error) {
	if !slices.Contains(channels, channel) {
		return nil, fmt.Errorf("%w: channel must be one of markets, scores, plays, stats, live, futures", ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	registered := &registration{channel: channel, answer: make(chan subscribeResult, 1), playCursors: map[string]int64{}}
	if params != nil {
		registered.params = *params
	}
	answer := registered.answer

	m.mu.Lock()
	if m.ended {
		err := m.endErr
		m.mu.Unlock()
		if err == nil {
			err = ErrStreamClosed
		}
		return nil, err
	}
	if named {
		if _, taken := m.subscriptions[id]; taken {
			m.mu.Unlock()
			return nil, &StreamActionError{ID: id, Code: "duplicate_id", Message: fmt.Sprintf("a subscription with id %q already exists", id)}
		}
	} else {
		for {
			id = fmt.Sprintf("%s-%d", channel, m.nextID)
			m.nextID++
			if _, taken := m.subscriptions[id]; !taken {
				break
			}
		}
	}
	registered.id = id
	m.subscriptions[id] = registered
	m.order = append(m.order, id)
	if conn, generation := m.stream.current(); conn != nil {
		m.sendSubscribeLocked(conn, generation, registered, false)
	}
	m.mu.Unlock()

	timer := time.NewTimer(m.subscribeTimeout)
	defer timer.Stop()
	select {
	case result := <-answer:
		return result.subscription, result.err
	case <-ctx.Done():
		if result, answered := m.abandon(registered, answer); answered {
			return result.subscription, result.err
		}
		return nil, ctx.Err()
	case <-timer.C:
		if result, answered := m.abandon(registered, answer); answered {
			return result.subscription, result.err
		}
		return nil, &StreamActionError{ID: id, Message: fmt.Sprintf("the server did not answer the subscribe within %s", m.subscribeTimeout)}
	}
}

// abandon drops a subscription whose answer did not come in time. If the answer came after
// all, it is returned instead.
func (m *MultiplexedStream) abandon(registered *registration, answer chan subscribeResult) (subscribeResult, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if registered.answer == nil {
		return <-answer, true
	}
	registered.answer = nil
	if m.subscriptions[registered.id] == registered {
		m.removeLocked(registered.id)
		// The server may have taken the subscribe without answering, so take it back.
		conn, _ := m.stream.current()
		writeJSON(conn, streamAction{Action: "unsubscribe", ID: registered.id})
	}
	return subscribeResult{}, false
}

// Unsubscribe ends a subscription. It does nothing when the id is not subscribed.
//
// It cannot fail, so it returns nothing: the subscription ends here at once, also while the
// stream is reconnecting, and it is not subscribed again. The server confirms with an
// *UnsubscribedFrame when the stream is connected.
func (m *MultiplexedStream) Unsubscribe(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	registered, ok := m.subscriptions[id]
	if !ok {
		return
	}
	m.removeLocked(id)
	m.answerLocked(registered, nil, &StreamActionError{ID: id, Message: "the subscription was cancelled"})
	conn, _ := m.stream.current()
	writeJSON(conn, streamAction{Action: "unsubscribe", ID: id})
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
	conn, _ := m.stream.current()
	if !writeJSON(conn, streamAction{Action: "usage"}) {
		return &StreamActionError{Message: "the stream is not connected"}
	}
	return nil
}

func (m *MultiplexedStream) action(action, id string, params *SubscriptionParams) error {
	m.mu.Lock()
	_, ok := m.subscriptions[id]
	m.mu.Unlock()
	if !ok {
		return &StreamActionError{ID: id, Code: "not_found", Message: fmt.Sprintf("there is no subscription with id %q", id)}
	}
	request := streamAction{Action: action, ID: id}
	if params != nil {
		request.Params = params.wire()
	}
	conn, _ := m.stream.current()
	if !writeJSON(conn, request) {
		return &StreamActionError{ID: id, Message: "the stream is not connected"}
	}
	return nil
}

func (m *MultiplexedStream) removeLocked(id string) {
	delete(m.subscriptions, id)
	if i := slices.Index(m.order, id); i >= 0 {
		m.order = slices.Delete(m.order, i, i+1)
	}
}

// answerLocked gives a waiting Subscribe its result, once.
func (m *MultiplexedStream) answerLocked(registered *registration, subscription *Subscription, err error) {
	if registered.answer == nil {
		return
	}
	registered.answer <- subscribeResult{subscription: subscription, err: err}
	registered.answer = nil
}

// sendSubscribeLocked sends the subscribe for a subscription on a connection.
func (m *MultiplexedStream) sendSubscribeLocked(conn *websocket.Conn, generation uint64, registered *registration, afterReconnect bool) {
	params := registered.params
	if afterReconnect && registered.channel == ChannelPlays {
		// Replay without loss needs a position for every subscribed event.
		events := params.EventIDs
		complete := len(events) > 0 && len(events) <= maxResumeEvents
		for _, event := range events {
			if _, known := registered.playCursors[event]; !known {
				complete = false
			}
		}
		if complete {
			plays := make(map[string]int64, len(events))
			for _, event := range events {
				plays[event] = registered.playCursors[event]
			}
			params.Snapshot = false
			params.BeforeSequence = nil
			params.AfterSequence = nil
			params.ResumePlays = plays
		}
	}
	registered.lastSubSequence = 0
	wire := params.wire()
	if writeJSON(conn, struct {
		Action  string            `json:"action"`
		ID      string            `json:"id"`
		Channel Channel           `json:"channel"`
		Params  *subscriptionWire `json:"params"`
	}{"subscribe", registered.id, registered.channel, wire}) {
		registered.sentOn = generation
	}
}

// onConnected subscribes again on a new connection.
func (m *MultiplexedStream) onConnected(conn *websocket.Conn, generation uint64, reconnected bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range m.order {
		// A subscribe made while this connection was opening may have been sent on it already.
		if registered := m.subscriptions[id]; registered.sentOn != generation {
			m.sendSubscribeLocked(conn, generation, registered, reconnected)
		}
	}
}

// onEnded fails the subscribes still waiting when the stream ends.
func (m *MultiplexedStream) onEnded(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ended = true
	m.endErr = err
	for _, registered := range m.subscriptions {
		failure := err
		if failure == nil {
			failure = &StreamActionError{ID: registered.id, Message: "the stream was closed"}
		}
		m.answerLocked(registered, nil, failure)
	}
	m.subscriptions = map[string]*registration{}
	m.order = nil
}

// onFrame follows the subscriptions through the frames the server sends.
func (m *MultiplexedStream) onFrame(head *frameHead, message StreamMessage) {
	var gap *StreamGap
	m.mu.Lock()
	if id := string(head.DeltaLastID); id != "" {
		m.lastDeltaID = id
	}
	registered := m.subscriptions[head.ID]
	switch head.kind {
	case "delta":
		if registered == nil {
			break
		}
		if head.SubSequence != nil {
			expected := registered.lastSubSequence + 1
			if registered.lastSubSequence > 0 && *head.SubSequence != expected {
				gap = &StreamGap{ID: registered.id, Expected: expected, Received: *head.SubSequence}
			}
			registered.lastSubSequence = *head.SubSequence
		}
		if play, ok := message.(*PlayDelta); ok {
			event, sequence := play.Data.GetEventID(), play.Data.GetSequence()
			if event != "" && sequence > registered.playCursors[event] {
				registered.playCursors[event] = sequence
			}
		}
	case "subscribed":
		if registered != nil {
			registered.lastSubSequence = 0
			m.answerLocked(registered, &Subscription{ID: registered.id, Channel: registered.channel, stream: m}, nil)
		}
	case "error":
		// The server refused a subscription that was waiting for its answer.
		if registered != nil && registered.answer != nil {
			m.removeLocked(registered.id)
			text := head.Message
			if text == "" {
				text = "the subscription was refused"
			}
			m.answerLocked(registered, nil, &StreamActionError{ID: registered.id, Code: head.Code, Message: text})
		}
	case "unsubscribed":
		// The server removed it, for example after a failed first snapshot.
		if registered != nil {
			m.removeLocked(registered.id)
			text := head.Message
			if text == "" {
				text = "the server removed the subscription"
			}
			m.answerLocked(registered, nil, &StreamActionError{ID: registered.id, Message: text})
		}
	case "resume_complete":
		if registered != nil {
			for event, sequence := range head.Cursors {
				if sequence > registered.playCursors[event] {
					registered.playCursors[event] = sequence
				}
			}
		}
	}
	m.mu.Unlock()
	if gap != nil && m.onGap != nil {
		m.onGap(*gap)
	}
}
