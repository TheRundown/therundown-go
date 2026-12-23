package therundown

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
)

// A StreamMessage is one message from a stream. Tell the messages apart with a type switch:
//
//	switch m := message.(type) {
//	case *therundown.MarketPriceMessage:
//		shown := m.Data.GetPrice()
//		if m.Data.GetClosedAt() != "" {
//			shown = "closed" // a closed line keeps its last price
//		}
//		fmt.Println(m.Data.GetEventID(), m.Data.GetLine(), shown)
//	case *therundown.UsageMessage:
//		fmt.Println(m.Data.GetRemaining(), "data points left")
//	}
//
// A *ResyncHintFrame (multiplexed stream) or *ResyncHintMessage (markets stream) says the server
// may have missed some price updates.
//
// A message of a type this version of the package does not know arrives as an *UnknownFrame,
// never as an error.
type StreamMessage interface {
	// MessageType returns the type of the message as the API names it, such as market_price,
	// delta or snapshot.
	MessageType() string
	// Raw returns the message as the server sent it, for a field this version of the package
	// does not know or to pass the message on unchanged. Do not modify it.
	Raw() []byte

	// streamMessage keeps the set of message types to the ones in this package, so that the
	// interface can gain methods without breaking anyone.
	streamMessage()
}

// frameBase holds the message as the server sent it. Every message type embeds it.
type frameBase struct {
	raw []byte
}

// Raw returns the message as the server sent it. Do not modify it.
func (f *frameBase) Raw() []byte { return f.raw }

func (f *frameBase) streamMessage() {}

// StreamMeta is the meta object of a message in the API's { meta, data } envelope.
type StreamMeta struct {
	// Type says what the message carries.
	Type string `json:"type"`
	// Version is the API version of the payload, such as v2. Heartbeat and usage messages leave
	// it out.
	Version string `json:"version,omitempty"`
	// Timestamp is when the server produced the message, in Unix seconds.
	Timestamp int64 `json:"timestamp,omitempty"`
	// TimestampMS is the same in Unix milliseconds. Compare it with your clock to see whether your
	// program keeps up. Heartbeat and usage messages leave it out.
	TimestampMS int64 `json:"timestamp_ms,omitempty"`
}

// A MarketPriceMessage is one price change. The markets stream and the V1 stream deliver it.
type MarketPriceMessage struct {
	frameBase
	Meta StreamMeta
	Data *MarketPriceUpdate
}

// MessageType returns "market_price".
func (*MarketPriceMessage) MessageType() string { return "market_price" }

// A ScoreMessage is a score, clock or status change. The V1 stream delivers it.
type ScoreMessage struct {
	frameBase
	Meta StreamMeta
	Data *ScoreUpdate
}

// MessageType returns "score".
func (*ScoreMessage) MessageType() string { return "score" }

// A PlayMessage is one play, sent outside a subscription.
type PlayMessage struct {
	frameBase
	Meta StreamMeta
	Data *PlayUpdate
}

// MessageType returns "play".
func (*PlayMessage) MessageType() string { return "play" }

// A GameStatsMessage holds box-score statistics that changed, sent outside a subscription.
type GameStatsMessage struct {
	frameBase
	Meta StreamMeta
	Data *GameStatsUpdate
}

// MessageType returns "game_stats".
func (*GameStatsMessage) MessageType() string { return "game_stats" }

// A HeartbeatMessage is the keep-alive the server sends every 15 seconds. It is delivered when
// the stream was opened with WithHeartbeats.
type HeartbeatMessage struct {
	frameBase
	Meta StreamMeta
	Data *StreamHeartbeat
}

// MessageType returns "heartbeat".
func (*HeartbeatMessage) MessageType() string { return "heartbeat" }

// A ResyncHintMessage says the server may have missed some price updates on the markets stream.
// The connection stays open. Load the current prices over REST. To get every change, read
// client.Markets.Delta from your checkpoint; this stream carries no cursor.
type ResyncHintMessage struct {
	frameBase
	Meta StreamMeta
	Data *StreamResyncHint
}

// MessageType returns "resync_hint".
func (*ResyncHintMessage) MessageType() string { return "resync_hint" }

// StreamResyncHint is the payload of a ResyncHintMessage.
type StreamResyncHint struct {
	// Code is a machine-readable code.
	Code string `json:"code"`
	// Reason says why updates may have been missed, such as queue_overflow.
	Reason string `json:"reason"`
	// Message is the server's note.
	Message string `json:"message"`
}

// A UsageMessage reports data point usage for the key. It is never billed.
type UsageMessage struct {
	frameBase
	Meta StreamMeta
	Data *StreamUsage
}

// MessageType returns "usage".
func (*UsageMessage) MessageType() string { return "usage" }

// A V1LineMessage is a legacy V1 line change, delivered by the V1 stream. Meta.Type is the line
// family, such as moneyline, spread_live or total_first_half_live, and decides which price
// fields of Data are set.
type V1LineMessage struct {
	frameBase
	Meta StreamMeta
	Data *V1LineUpdate
}

// MessageType returns the line family, such as "moneyline".
func (m *V1LineMessage) MessageType() string { return m.Meta.Type }

// A StreamErrorFrame is an error the server reports on a stream. On the multiplexed stream ID
// names the subscription the error is about. An error with no ID concerns the whole connection.
type StreamErrorFrame struct {
	frameBase
	// ID is the subscription the error is about. It is empty for a connection-level error.
	ID string
	// Code is a machine-readable code such as forbidden, duplicate_id or buffer_overflow.
	Code string
	// Message describes the error.
	Message string
	// Sequence is the connection-wide counter of the frame, when the server sends one.
	Sequence int64
}

// MessageType returns "error".
func (*StreamErrorFrame) MessageType() string { return "error" }

// An UnknownFrame is a message of a type this version of the package does not know, or one it
// could not read. Raw returns everything the server sent.
type UnknownFrame struct {
	frameBase
	// Type is the type of the message as the API names it. It can be empty.
	Type string
	// Err is set when the message is of a known type but could not be read.
	Err error
}

// MessageType returns the type of the message as the API names it.
func (f *UnknownFrame) MessageType() string { return f.Type }

// A Channel is a channel of the multiplexed stream.
type Channel string

// The channels of the multiplexed stream.
const (
	// ChannelMarkets carries price changes for game markets.
	ChannelMarkets Channel = "markets"
	// ChannelScores carries score, clock and status changes.
	ChannelScores Channel = "scores"
	// ChannelPlays carries plays.
	ChannelPlays Channel = "plays"
	// ChannelStats carries box-score statistics.
	ChannelStats Channel = "stats"
	// ChannelLive carries scores with game state, plays and statistics.
	ChannelLive Channel = "live"
	// ChannelFutures carries price changes for futures markets.
	ChannelFutures Channel = "futures"
)

// A SubscribedFrame says the server accepted a subscription.
type SubscribedFrame struct {
	frameBase
	// ID is the subscription.
	ID string
	// Message is the server's note, such as "subscribed to plays".
	Message string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
	// ExcludeAlternatesAffiliateIDs lists the sportsbook IDs applied for the filter of the same
	// name, when it was requested.
	ExcludeAlternatesAffiliateIDs []int64
}

// MessageType returns "subscribed".
func (*SubscribedFrame) MessageType() string { return "subscribed" }

// An UnsubscribedFrame says the server removed a subscription, after Unsubscribe or a failed
// first snapshot.
type UnsubscribedFrame struct {
	frameBase
	// ID is the subscription.
	ID string
	// Message is the server's note.
	Message string
}

// MessageType returns "unsubscribed".
func (*UnsubscribedFrame) MessageType() string { return "unsubscribed" }

// An EventsSnapshotFrame is a snapshot of events with their scores and, on the markets channel,
// their prices.
type EventsSnapshotFrame struct {
	frameBase
	// ID is the subscription the snapshot belongs to.
	ID string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
	// Channel is the subscription's channel.
	Channel Channel
	// DeltaLastID is a position in the market delta feed taken before the snapshot was read, the
	// lowest of the parts sent so far. A later part can lower it, so take your checkpoint from
	// snapshot_complete.
	DeltaLastID string
	// Scope holds the filters the server applied.
	Scope map[string]any
	// Data holds the events.
	Data *EventsResponse
}

// MessageType returns "snapshot".
func (*EventsSnapshotFrame) MessageType() string { return "snapshot" }

// A PlaysSnapshotCursor says how many plays a play snapshot holds and the range of their
// sequences.
type PlaysSnapshotCursor struct {
	Count          int64 `json:"count"`
	OldestSequence int64 `json:"oldest_sequence"`
	NewestSequence int64 `json:"newest_sequence"`
}

// A PlaysSnapshotFrame is a snapshot of the plays of one event.
type PlaysSnapshotFrame struct {
	frameBase
	// ID is the subscription the snapshot belongs to.
	ID string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
	// Channel is the subscription's channel.
	Channel Channel
	// DeltaLastID is a position in the market delta feed taken before the snapshot was read, the
	// lowest of the parts sent so far. A later part can lower it, so take your checkpoint from
	// snapshot_complete.
	DeltaLastID string
	// Scope holds the filters the server applied.
	Scope map[string]any
	// Cursor says how many plays the snapshot holds and the range of their sequences. It is nil
	// when the server sends none.
	Cursor *PlaysSnapshotCursor
	// Data holds the plays.
	Data *PlaysResponse
}

// MessageType returns "snapshot".
func (*PlaysSnapshotFrame) MessageType() string { return "snapshot" }

// A FuturesSnapshotFrame is a snapshot of futures competitions.
type FuturesSnapshotFrame struct {
	frameBase
	// ID is the subscription the snapshot belongs to.
	ID string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
	// Channel is the subscription's channel.
	Channel Channel
	// DeltaLastID is a position in the market delta feed taken before the snapshot was read, the
	// lowest of the parts sent so far. A later part can lower it, so take your checkpoint from
	// snapshot_complete.
	DeltaLastID string
	// Scope holds the filters the server applied.
	Scope map[string]any
	// Data holds the competitions.
	Data *FuturesEventsResponse
}

// MessageType returns "snapshot".
func (*FuturesSnapshotFrame) MessageType() string { return "snapshot" }

// A SnapshotCompleteFrame says every snapshot frame for a request has been sent. Live updates
// follow.
type SnapshotCompleteFrame struct {
	frameBase
	// ID is the subscription.
	ID string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
	// Channel is the subscription's channel.
	Channel Channel
	// DeltaLastID is the lowest position in the market delta feed taken before the snapshot was
	// read. Once you have applied the whole snapshot, it is a checkpoint for Markets.Delta.
	DeltaLastID string
	// Message is the server's note.
	Message string
}

// MessageType returns "snapshot_complete".
func (*SnapshotCompleteFrame) MessageType() string { return "snapshot_complete" }

// A SnapshotErrorFrame says a snapshot could not be produced. Code says why, for example
// missing_snapshot_params, snapshot_rate_limited or resync_cooldown.
type SnapshotErrorFrame struct {
	frameBase
	// ID is the subscription.
	ID string
	// Code is a machine-readable code.
	Code string
	// Message describes the problem.
	Message string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
}

// MessageType returns "snapshot_error".
func (*SnapshotErrorFrame) MessageType() string { return "snapshot_error" }

// A ResyncAckFrame says the snapshot asked for with Resync has been delivered. The live updates
// continue.
type ResyncAckFrame struct {
	frameBase
	// ID is the subscription.
	ID string
	// Message is the server's note.
	Message string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
}

// MessageType returns "resync_ack".
func (*ResyncAckFrame) MessageType() string { return "resync_ack" }

// A ResyncHintFrame says the server may have missed some price updates on a markets or futures
// subscription. The connection stays open. Call Resync for its current prices, or load them over
// REST if the server refuses with resync_cooldown. To get every change, read client.Markets.Delta
// from your checkpoint. This is not a skipped sub_sequence, which OnStreamGap reports.
type ResyncHintFrame struct {
	frameBase
	// ID is the subscription.
	ID string
	// Code is a machine-readable code.
	Code string
	// Message is the server's note.
	Message string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
}

// MessageType returns "resync_hint".
func (*ResyncHintFrame) MessageType() string { return "resync_hint" }

// A ResumeCompleteFrame says a play replay requested with ResumePlays has caught up. Live plays
// follow.
type ResumeCompleteFrame struct {
	frameBase
	// ID is the subscription.
	ID string
	// Sequence is the connection-wide counter of the frame.
	Sequence int64
	// Cursors holds, for each event, the highest play sequence that was replayed.
	Cursors map[string]int64
}

// MessageType returns "resume_complete".
func (*ResumeCompleteFrame) MessageType() string { return "resume_complete" }

// A MarketPriceDelta is a price change on a subscription of the multiplexed stream.
type MarketPriceDelta struct {
	frameBase
	// ID is the subscription this update belongs to.
	ID string
	// Sequence is a counter across the whole connection. Use SubSequence, not this, to detect
	// gaps.
	Sequence int64
	// SubSequence is a counter for this subscription that goes up by one per update, from 1.
	SubSequence int64
	// DeltaLastID is a recent position in the market delta feed when this update was sent. It is
	// not this update's own position and can be past changes you have not received, so do not
	// resume Markets.Delta from it: keep a checkpoint instead.
	DeltaLastID string
	// Meta is the meta object of the update.
	Meta StreamMeta
	// Data is the price change.
	Data *MarketPriceUpdate
}

// MessageType returns "delta".
func (*MarketPriceDelta) MessageType() string { return "delta" }

// A ScoreDelta is a score, clock or status change on a subscription of the multiplexed stream.
type ScoreDelta struct {
	frameBase
	// ID is the subscription this update belongs to.
	ID string
	// Sequence is a counter across the whole connection. Use SubSequence, not this, to detect
	// gaps.
	Sequence int64
	// SubSequence is a counter for this subscription that goes up by one per update, from 1.
	SubSequence int64
	// DeltaLastID is a recent position in the market delta feed when this update was sent. It is
	// not this update's own position and can be past changes you have not received, so do not
	// resume Markets.Delta from it: keep a checkpoint instead.
	// On score, play and game_stats deltas it is still a markets delta position, not a play or
	// stat cursor.
	DeltaLastID string
	// Meta is the meta object of the update.
	Meta StreamMeta
	// Data is the change.
	Data *ScoreUpdate
}

// MessageType returns "delta".
func (*ScoreDelta) MessageType() string { return "delta" }

// A PlayDelta is one play on a subscription of the multiplexed stream.
type PlayDelta struct {
	frameBase
	// ID is the subscription this update belongs to.
	ID string
	// Sequence is a counter across the whole connection. Use SubSequence, not this, to detect
	// gaps.
	Sequence int64
	// SubSequence is a counter for this subscription that goes up by one per update, from 1.
	SubSequence int64
	// DeltaLastID is a recent position in the market delta feed when this update was sent. It is
	// not this update's own position and can be past changes you have not received, so do not
	// resume Markets.Delta from it: keep a checkpoint instead.
	// On score, play and game_stats deltas it is still a markets delta position, not a play or
	// stat cursor.
	DeltaLastID string
	// Meta is the meta object of the update.
	Meta StreamMeta
	// Data is the play.
	Data *PlayUpdate
}

// MessageType returns "delta".
func (*PlayDelta) MessageType() string { return "delta" }

// A GameStatsDelta holds box-score statistics that changed, on a subscription of the
// multiplexed stream.
type GameStatsDelta struct {
	frameBase
	// ID is the subscription this update belongs to.
	ID string
	// Sequence is a counter across the whole connection. Use SubSequence, not this, to detect
	// gaps.
	Sequence int64
	// SubSequence is a counter for this subscription that goes up by one per update, from 1.
	SubSequence int64
	// DeltaLastID is a recent position in the market delta feed when this update was sent. It is
	// not this update's own position and can be past changes you have not received, so do not
	// resume Markets.Delta from it: keep a checkpoint instead.
	// On score, play and game_stats deltas it is still a markets delta position, not a play or
	// stat cursor.
	DeltaLastID string
	// Meta is the meta object of the update.
	Meta StreamMeta
	// Data holds the rows that changed.
	Data *GameStatsUpdate
}

// MessageType returns "delta".
func (*GameStatsDelta) MessageType() string { return "delta" }

// frameHead holds the parts of a frame that say what it is, read in one pass. The payload in
// data is read afterwards, once its type is known.
type frameHead struct {
	Type         string               `json:"type"`
	Meta         StreamMeta           `json:"meta"`
	Data         json.RawMessage      `json:"data"`
	ID           string               `json:"id"`
	Sequence     int64                `json:"sequence"`
	SubSequence  int64                `json:"sub_sequence"`
	DeltaLastID  IntOrString          `json:"delta_last_id"`
	Channel      string               `json:"channel"`
	SnapshotType string               `json:"snapshot_type"`
	Code         string               `json:"code"`
	Message      string               `json:"message"`
	Scope        map[string]any       `json:"scope"`
	Cursor       *PlaysSnapshotCursor `json:"cursor"`
	Cursors      map[string]int64     `json:"cursors"`
	Excluded     []int64              `json:"exclude_alternates_affiliate_ids"`

	// kind is the frame's own type, or else meta.type.
	kind string
}

// payload reads a payload into a new value. A missing payload gives an empty value.
func payload[T any](data json.RawMessage) (*T, error) {
	out := new(T)
	if len(data) == 0 {
		return out, nil
	}
	return out, json.Unmarshal(data, out)
}

// decodeFrame turns a frame into a message. It returns nil for a frame that is not a JSON
// object, which is ignored. On the V1 stream a message of an unknown type is a line change.
func decodeFrame(raw []byte, v1 bool) (*frameHead, StreamMessage) {
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return nil, nil
	}
	head, base := &frameHead{}, frameBase{raw: raw}
	err := json.Unmarshal(raw, head)
	var typeErr *json.UnmarshalTypeError
	if err != nil && !errors.As(err, &typeErr) {
		return nil, nil
	}
	head.kind = cmp.Or(head.Type, head.Meta.Type)
	head.Meta.Type = cmp.Or(head.Meta.Type, head.kind)
	var message StreamMessage
	if err == nil {
		message, err = head.message(base, v1)
	}
	if err != nil {
		// A field has a type this version does not expect. What could be read is kept.
		return head, &UnknownFrame{frameBase: base, Type: head.kind, Err: err}
	}
	return head, message
}

// message builds the typed message for a frame.
func (h *frameHead) message(base frameBase, v1 bool) (StreamMessage, error) {
	deltaLastID := string(h.DeltaLastID)
	switch h.kind {
	case "market_price":
		data, err := payload[MarketPriceUpdate](h.Data)
		return &MarketPriceMessage{frameBase: base, Meta: h.Meta, Data: data}, err
	case "score":
		data, err := payload[ScoreUpdate](h.Data)
		return &ScoreMessage{frameBase: base, Meta: h.Meta, Data: data}, err
	case "play":
		data, err := payload[PlayUpdate](h.Data)
		return &PlayMessage{frameBase: base, Meta: h.Meta, Data: data}, err
	case "game_stats":
		data, err := payload[GameStatsUpdate](h.Data)
		return &GameStatsMessage{frameBase: base, Meta: h.Meta, Data: data}, err
	case "heartbeat":
		data, err := payload[StreamHeartbeat](h.Data)
		return &HeartbeatMessage{frameBase: base, Meta: h.Meta, Data: data}, err
	case "usage":
		data, err := payload[StreamUsage](h.Data)
		return &UsageMessage{frameBase: base, Meta: h.Meta, Data: data}, err
	case "error":
		return &StreamErrorFrame{frameBase: base, ID: h.ID, Code: h.Code, Message: h.Message, Sequence: h.Sequence}, nil
	case "subscribed":
		return &SubscribedFrame{frameBase: base, ID: h.ID, Message: h.Message, Sequence: h.Sequence, ExcludeAlternatesAffiliateIDs: h.Excluded}, nil
	case "unsubscribed":
		return &UnsubscribedFrame{frameBase: base, ID: h.ID, Message: h.Message}, nil
	case "snapshot_complete":
		return &SnapshotCompleteFrame{frameBase: base, ID: h.ID, Sequence: h.Sequence, Channel: Channel(h.Channel), DeltaLastID: deltaLastID, Message: h.Message}, nil
	case "snapshot_error":
		return &SnapshotErrorFrame{frameBase: base, ID: h.ID, Code: h.Code, Message: h.Message, Sequence: h.Sequence}, nil
	case "resync_hint":
		if h.Type == "" {
			data, err := payload[StreamResyncHint](h.Data)
			return &ResyncHintMessage{frameBase: base, Meta: h.Meta, Data: data}, err
		}
		return &ResyncHintFrame{frameBase: base, ID: h.ID, Code: h.Code, Message: h.Message, Sequence: h.Sequence}, nil
	case "resync_ack":
		return &ResyncAckFrame{frameBase: base, ID: h.ID, Message: h.Message, Sequence: h.Sequence}, nil
	case "resume_complete":
		return &ResumeCompleteFrame{frameBase: base, ID: h.ID, Sequence: h.Sequence, Cursors: h.Cursors}, nil
	case "snapshot":
		switch h.SnapshotType {
		case "events":
			data, err := payload[EventsResponse](h.Data)
			return &EventsSnapshotFrame{frameBase: base, ID: h.ID, Sequence: h.Sequence, Channel: Channel(h.Channel), DeltaLastID: deltaLastID, Scope: h.Scope, Data: data}, err
		case "plays":
			data, err := payload[PlaysResponse](h.Data)
			return &PlaysSnapshotFrame{frameBase: base, ID: h.ID, Sequence: h.Sequence, Channel: Channel(h.Channel), DeltaLastID: deltaLastID, Scope: h.Scope, Cursor: h.Cursor, Data: data}, err
		case "futures":
			data, err := payload[FuturesEventsResponse](h.Data)
			return &FuturesSnapshotFrame{frameBase: base, ID: h.ID, Sequence: h.Sequence, Channel: Channel(h.Channel), DeltaLastID: deltaLastID, Scope: h.Scope, Data: data}, err
		}
	case "delta":
		return h.delta(base)
	default:
		if v1 && h.Type == "" && h.kind != "" {
			data, err := payload[V1LineUpdate](h.Data)
			return &V1LineMessage{frameBase: base, Meta: h.Meta, Data: data}, err
		}
	}
	return &UnknownFrame{frameBase: base, Type: h.kind}, nil
}

// delta builds the message for a delta frame, whose data is itself a { meta, data } envelope.
func (h *frameHead) delta(base frameBase) (StreamMessage, error) {
	var inner struct {
		Meta StreamMeta      `json:"meta"`
		Data json.RawMessage `json:"data"`
	}
	if len(h.Data) > 0 {
		if err := json.Unmarshal(h.Data, &inner); err != nil {
			return nil, err
		}
	}
	deltaLastID := string(h.DeltaLastID)
	switch inner.Meta.Type {
	case "market_price":
		data, err := payload[MarketPriceUpdate](inner.Data)
		return &MarketPriceDelta{frameBase: base, ID: h.ID, Sequence: h.Sequence, SubSequence: h.SubSequence, DeltaLastID: deltaLastID, Meta: inner.Meta, Data: data}, err
	case "score":
		data, err := payload[ScoreUpdate](inner.Data)
		return &ScoreDelta{frameBase: base, ID: h.ID, Sequence: h.Sequence, SubSequence: h.SubSequence, DeltaLastID: deltaLastID, Meta: inner.Meta, Data: data}, err
	case "play":
		data, err := payload[PlayUpdate](inner.Data)
		return &PlayDelta{frameBase: base, ID: h.ID, Sequence: h.Sequence, SubSequence: h.SubSequence, DeltaLastID: deltaLastID, Meta: inner.Meta, Data: data}, err
	case "game_stats":
		data, err := payload[GameStatsUpdate](inner.Data)
		return &GameStatsDelta{frameBase: base, ID: h.ID, Sequence: h.Sequence, SubSequence: h.SubSequence, DeltaLastID: deltaLastID, Meta: inner.Meta, Data: data}, err
	}
	return &UnknownFrame{frameBase: base, Type: h.kind}, nil
}
