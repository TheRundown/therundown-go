package therundown

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
)

// decodedAs is the type a frame of each kind becomes.
var decodedAs = map[string]StreamMessage{
	"subscribed":         &SubscribedFrame{},
	"unsubscribed":       &UnsubscribedFrame{},
	"snapshot.events":    &EventsSnapshotFrame{},
	"snapshot.plays":     &PlaysSnapshotFrame{},
	"snapshot.futures":   &FuturesSnapshotFrame{},
	"snapshot_complete":  &SnapshotCompleteFrame{},
	"snapshot_error":     &SnapshotErrorFrame{},
	"resync_ack":         &ResyncAckFrame{},
	"resume_complete":    &ResumeCompleteFrame{},
	"resync_hint":        &ResyncHintFrame{},
	"resync_hint.meta":   &ResyncHintMessage{},
	"error":              &StreamErrorFrame{},
	"usage":              &UsageMessage{},
	"heartbeat":          &HeartbeatMessage{},
	"delta.market_price": &MarketPriceDelta{},
	"delta.score":        &ScoreDelta{},
	"delta.play":         &PlayDelta{},
	"delta.game_stats":   &GameStatsDelta{},
	"market_price":       &MarketPriceMessage{},
	"score":              &ScoreMessage{},
	"v1_line":            &V1LineMessage{},
}

// Frames captured from the live API keep their type and everything in them.
func TestCapturedFrames(t *testing.T) {
	data, err := os.ReadFile("testdata/stream_frames.json")
	if err != nil {
		t.Fatal(err)
	}
	var captured struct {
		Frames []struct {
			Name, Stream, Kind string
			Frame              json.RawMessage
		}
	}
	if err := json.Unmarshal(data, &captured); err != nil || len(captured.Frames) != 51 {
		t.Fatalf("%d captured frames (%v), want 51", len(captured.Frames), err)
	}
	for _, f := range captured.Frames {
		for _, v1 := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/v1=%v", f.Name, v1), func(t *testing.T) {
				_, message := decodeFrame(f.Frame, v1)
				want := decodedAs[f.Kind]
				if f.Kind == "v1_line" && !v1 {
					want = &UnknownFrame{}
				}
				if reflect.TypeOf(message) != reflect.TypeOf(want) {
					t.Fatalf("the message is a %T, want a %T", message, want)
				}
				if string(message.Raw()) != string(f.Frame) {
					t.Errorf("Raw is not the frame as it was sent")
				}
				var frame map[string]any
				mustDecode(string(f.Frame), &frame)
				meta, _ := frame["meta"].(map[string]any)
				kind := frame["type"]
				if kind == nil {
					kind = meta["type"]
				}
				if message.MessageType() != kind {
					t.Errorf("MessageType = %q, want %v", message.MessageType(), kind)
				}
				if _, unknown := message.(*UnknownFrame); unknown {
					return
				}
				// A delta holds an envelope of its own, and its message has that one's meta and data.
				if inner, ok := frame["data"].(map[string]any); ok && kind == "delta" {
					frame["meta"], frame["data"] = inner["meta"], inner["data"]
				}
				delete(frame, "type")
				delete(frame, "snapshot_type")
				for key, value := range frame {
					field := reflect.ValueOf(message).Elem().FieldByNameFunc(func(name string) bool {
						return strings.EqualFold(name, strings.ReplaceAll(key, "_", ""))
					})
					if !field.IsValid() {
						t.Errorf("a %T has no field for %q", message, key)
						continue
					}
					text, _ := json.Marshal(field.Interface())
					var got any
					mustDecode(string(text), &got)
					for _, loss := range lost(key, value, got) {
						t.Error(loss)
					}
				}
			})
		}
	}
}

func TestFramesThatAreNotUnderstood(t *testing.T) {
	const bad = "a field of the wrong type"
	for _, tc := range []struct {
		frame string
		v1    bool
		// kind is the type of the UnknownFrame, and "-" when there is no message at all.
		kind, err string
	}{
		{frame: "not json", kind: "-"},
		{frame: "[1,2]", kind: "-"},
		{frame: "null", kind: "-"},
		{frame: " \t\r\n ", kind: "-"},
		{frame: "", kind: "-"},
		{frame: `{"type":"subscribed`, kind: "-"},
		{frame: `{"type":"subscribed"} extra`, kind: "-"},
		{frame: `{}`},
		{frame: `{"type":"brand_new","x":1}`, kind: "brand_new"},
		{frame: `{"type":"subscribed","id":7}`, kind: "subscribed", err: bad},
		{frame: `{"meta":{"type":"market_price"},"data":"oops"}`, kind: "market_price", err: bad},
		{frame: `{"type":"delta","id":"x"}`, kind: "delta"},
		{frame: `{"type":"delta","id":"x","data":"oops"}`, kind: "delta", err: bad},
		{frame: `{"type":"delta","id":"x","data":{"meta":{"type":"mystery"},"data":{}}}`, kind: "delta"},
		{frame: `{"type":"delta","id":"x","data":{"meta":{"type":"play"},"data":"oops"}}`, kind: "delta", err: bad},
		{frame: `{"type":"snapshot","id":"x","snapshot_type":"nope","data":{}}`, kind: "snapshot"},
		// On the V1 stream, a frame with only a meta type is a line change, whatever that type.
		{frame: `{"type":"brand_new","meta":{"type":"moneyline"},"data":{}}`, v1: true, kind: "brand_new"},
		{frame: `{"meta":{},"data":{}}`, v1: true},
		{frame: `{"meta":{"type":"moneyline"},"data":"oops"}`, v1: true, kind: "moneyline", err: bad},
	} {
		_, message := decodeFrame([]byte(tc.frame), tc.v1)
		unknown, ok := message.(*UnknownFrame)
		if tc.kind == "-" {
			if message != nil {
				t.Errorf("%s became %#v, want nothing", tc.frame, message)
			}
			continue
		}
		if !ok || unknown.Type != tc.kind || unknown.MessageType() != tc.kind || string(unknown.Raw()) != tc.frame {
			t.Errorf("%s became %#v, want an UnknownFrame of type %q", tc.frame, message, tc.kind)
			continue
		}
		if bad := errors.As(unknown.Err, new(*json.UnmarshalTypeError)); bad != (tc.err != "") || !bad && unknown.Err != nil {
			t.Errorf("%s has the error %v", tc.frame, unknown.Err)
		}
	}
}

// Data is never nil, so a message can be read without a check.
func TestFramesWithoutData(t *testing.T) {
	for _, kind := range []string{"market_price", "score", "play", "game_stats", "heartbeat", "usage"} {
		for _, frame := range []string{`{"meta":{"type":%q}}`, `{"meta":{"type":%q},"data":null}`, ` {"type":%q}`} {
			_, message := decodeFrame([]byte(fmt.Sprintf(frame, kind)), false)
			if message == nil || message.MessageType() != kind {
				t.Fatalf("message = %#v, want a %s", message, kind)
			}
			fields := reflect.ValueOf(message).Elem()
			if data, _ := json.Marshal(fields.FieldByName("Data").Interface()); string(data) != "{}" {
				t.Errorf("%s: Data = %s, want {}", kind, data)
			}
			if meta := fields.FieldByName("Meta").Interface(); meta != (StreamMeta{Type: kind}) {
				t.Errorf("%s: Meta = %+v, want only the type", kind, meta)
			}
		}
	}
}

// A resync_hint has two shapes, told apart by where the type is: a top-level type on the
// multiplexed stream, and meta.type in an envelope on the markets stream. Fields the package does
// not know are ignored.
func TestResyncHintDecoding(t *testing.T) {
	const (
		mux      = `{"type":"resync_hint","id":"nba-markets","code":"history_tail_gap","message":"history tail dropped rows (queue_overflow); send resync or fetch REST snapshot/delta to catch up","sequence":812}`
		markets  = `{"meta":{"type":"resync_hint","version":"v2","timestamp":1797440000,"timestamp_ms":1797440000123},"data":{"code":"history_tail_gap","reason":"queue_overflow","message":"history tail dropped rows; fetch REST snapshot/delta to catch up"}}`
		extra    = `{"type":"resync_hint","id":"nba-markets","code":"history_tail_gap","message":"m","sequence":812,"delta_last_id":"10202586100","cursor":{"a":1}}`
		extraEnv = `{"meta":{"type":"resync_hint","version":"v2","extra":true},"data":{"code":"c","reason":"r","message":"m","delta_last_id":"7"},"more":1}`
	)
	for _, frame := range []string{mux, extra} {
		_, message := decodeFrame([]byte(frame), false)
		hint, ok := message.(*ResyncHintFrame)
		if !ok {
			t.Fatalf("%s became a %T, want a *ResyncHintFrame", frame, message)
		}
		if hint.ID != "nba-markets" || hint.Code != "history_tail_gap" || hint.Sequence != 812 || hint.Message == "" || hint.MessageType() != "resync_hint" || string(hint.Raw()) != frame {
			t.Errorf("hint = %+v", hint)
		}
	}
	for _, frame := range []string{markets, extraEnv} {
		for _, v1 := range []bool{false, true} {
			_, message := decodeFrame([]byte(frame), v1)
			hint, ok := message.(*ResyncHintMessage)
			if !ok {
				t.Fatalf("%s became a %T, want a *ResyncHintMessage", frame, message)
			}
			if hint.Meta.Type != "resync_hint" || hint.Data == nil || hint.Data.Code == "" || hint.Data.Reason == "" || hint.Data.Message == "" || hint.MessageType() != "resync_hint" || string(hint.Raw()) != frame {
				t.Errorf("hint = %+v", hint)
			}
		}
	}
	_, message := decodeFrame([]byte(markets), false)
	if hint := message.(*ResyncHintMessage); hint.Data.Code != "history_tail_gap" || hint.Data.Reason != "queue_overflow" || hint.Meta.TimestampMS != 1797440000123 {
		t.Errorf("hint = %+v", hint)
	}
	// A wrongly typed field is kept as an unknown frame, as for every other type.
	_, message = decodeFrame([]byte(`{"type":"resync_hint","id":7}`), false)
	if _, ok := message.(*UnknownFrame); !ok {
		t.Errorf("a bad frame became a %T", message)
	}
}
