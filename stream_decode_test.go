package therundown

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// messageTypeForKind is the Go type decodeFrame must produce for each kind of captured frame.
var messageTypeForKind = map[string]string{
	"subscribed":         "*therundown.SubscribedFrame",
	"unsubscribed":       "*therundown.UnsubscribedFrame",
	"snapshot.events":    "*therundown.EventsSnapshotFrame",
	"snapshot.plays":     "*therundown.PlaysSnapshotFrame",
	"snapshot.futures":   "*therundown.FuturesSnapshotFrame",
	"snapshot_complete":  "*therundown.SnapshotCompleteFrame",
	"snapshot_error":     "*therundown.SnapshotErrorFrame",
	"resync_ack":         "*therundown.ResyncAckFrame",
	"resume_complete":    "*therundown.ResumeCompleteFrame",
	"error":              "*therundown.StreamErrorFrame",
	"usage":              "*therundown.UsageMessage",
	"heartbeat":          "*therundown.HeartbeatMessage",
	"delta.market_price": "*therundown.MarketPriceDelta",
	"delta.score":        "*therundown.ScoreDelta",
	"delta.play":         "*therundown.PlayDelta",
	"delta.game_stats":   "*therundown.GameStatsDelta",
	"market_price":       "*therundown.MarketPriceMessage",
	"score":              "*therundown.ScoreMessage",
	"v1_line":            "*therundown.V1LineMessage",
}

// headerFields maps the header keys of a frame to the field that holds them on a message.
var headerFields = map[string]string{
	"id":            "ID",
	"sequence":      "Sequence",
	"sub_sequence":  "SubSequence",
	"delta_last_id": "DeltaLastID",
	"channel":       "Channel",
	"scope":         "Scope",
	"cursor":        "Cursor",
	"cursors":       "Cursors",
	"code":          "Code",
	"message":       "Message",
}

// marshalDecoded marshals a value and decodes it again with numbers kept as text.
func marshalDecoded(t *testing.T, v any) any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	out, err := decodeNumbers(data)
	if err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
	return out
}

// wantProblems fails the test for every place where got does not carry want.
func wantProblems(t *testing.T, what string, want, got any) {
	t.Helper()
	var problems []string
	compareJSON(what, want, got, &problems)
	for _, problem := range problems {
		t.Errorf("%s", problem)
	}
}

func TestDecodeFrameOfEveryCapturedFrame(t *testing.T) {
	frames := capturedFrames()
	if len(frames) != 51 {
		t.Fatalf("%d captured frames, want 51", len(frames))
	}
	for _, f := range frames {
		for _, v1 := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/v1=%v", f.Name, v1), func(t *testing.T) {
				raw := []byte(f.Frame)
				head, message := decodeFrame(raw, v1)
				if message == nil || head == nil {
					t.Fatalf("decodeFrame returned no message")
				}
				wantType, known := messageTypeForKind[f.Kind]
				if !known {
					t.Fatalf("the kind %q is not in the table of this test", f.Kind)
				}
				if f.Kind == "v1_line" && !v1 {
					wantType = "*therundown.UnknownFrame"
				}
				if got := fmt.Sprintf("%T", message); got != wantType {
					t.Fatalf("type = %s, want %s", got, wantType)
				}
				if unknown, ok := message.(*UnknownFrame); ok && unknown.Err != nil {
					t.Errorf("UnknownFrame.Err = %v", unknown.Err)
				}
				if !bytes.Equal(message.Raw(), raw) {
					t.Errorf("Raw is not the frame byte for byte")
				}

				decoded, err := decodeNumbers(raw)
				if err != nil {
					t.Fatal(err)
				}
				frame := decoded.(map[string]any)
				meta, _ := frame["meta"].(map[string]any)
				wantMessageType, _ := frame["type"].(string)
				if wantMessageType == "" && meta != nil {
					wantMessageType, _ = meta["type"].(string)
				}
				if got := message.MessageType(); got != wantMessageType {
					t.Errorf("MessageType = %q, want %q", got, wantMessageType)
				}
				if _, unknown := message.(*UnknownFrame); unknown {
					return
				}
				checkDecodedFrame(t, f.Kind, frame, message)
			})
		}
	}
}

// checkDecodedFrame checks that a message carries everything of the frame it came from.
func checkDecodedFrame(t *testing.T, kind string, frame map[string]any, message StreamMessage) {
	t.Helper()
	value := reflect.ValueOf(message).Elem()
	isDelta := strings.HasPrefix(kind, "delta.")

	// The header fields, wherever the frame has them.
	for key, name := range headerFields {
		want, present := frame[key]
		if !present {
			continue
		}
		field := value.FieldByName(name)
		if !field.IsValid() {
			t.Errorf("the frame has %q but %T has no %s field", key, message, name)
			continue
		}
		wantProblems(t, key, want, marshalDecoded(t, field.Interface()))
	}

	// The envelope's meta. A delta keeps its meta one level down.
	wantMeta, _ := frame["meta"].(map[string]any)
	payload := frame["data"]
	if isDelta {
		inner, _ := frame["data"].(map[string]any)
		wantMeta, _ = inner["meta"].(map[string]any)
		payload = inner["data"]
	}
	if wantMeta != nil {
		field := value.FieldByName("Meta")
		if !field.IsValid() {
			t.Errorf("the frame has a meta but %T has no Meta field", message)
		} else {
			wantProblems(t, "meta", wantMeta, marshalDecoded(t, field.Interface()))
			meta := field.Interface().(StreamMeta)
			if want, _ := wantMeta["type"].(string); meta.Type != want {
				t.Errorf("Meta.Type = %q, want %q", meta.Type, want)
			}
			if want, ok := wantMeta["version"].(string); ok && meta.Version != want {
				t.Errorf("Meta.Version = %q, want %q", meta.Version, want)
			}
			if want, ok := wantMeta["timestamp"].(json.Number); ok && fmt.Sprint(meta.Timestamp) != want.String() {
				t.Errorf("Meta.Timestamp = %d, want %s", meta.Timestamp, want)
			}
		}
	}

	// The payload: nothing in it may be lost.
	if payload != nil {
		field := value.FieldByName("Data")
		if !field.IsValid() {
			t.Errorf("the frame has data but %T has no Data field", message)
			return
		}
		if field.IsNil() {
			t.Errorf("Data is nil although the frame has data")
			return
		}
		wantProblems(t, "data", payload, marshalDecoded(t, field.Interface()))
	}
}

func TestDecodeFrameRawIsTheInputWhateverItHolds(t *testing.T) {
	input := []byte(" \n\t{\"type\":\"subscribed\",\"id\":\"a\"}")
	_, message := decodeFrame(input, false)
	subscribed, ok := message.(*SubscribedFrame)
	if !ok || subscribed.ID != "a" {
		t.Fatalf("message = %#v, want a subscribed frame (leading white space is allowed)", message)
	}
	if !bytes.Equal(subscribed.Raw(), input) {
		t.Errorf("Raw = %q, want the input with its white space", subscribed.Raw())
	}
}

func TestDecodeFrameIgnoresWhatIsNotAJSONObject(t *testing.T) {
	inputs := map[string]string{
		"text":                    "not json",
		"an array":                "[1,2]",
		"a string":                `"text"`,
		"a number":                "42",
		"nothing":                 "",
		"white space":             " \t\r\n ",
		"an object that is cut":   `{"type":"subscribed`,
		"an object with trailing": `{"type":"subscribed"} extra`,
		"null":                    "null",
	}
	for name, input := range inputs {
		for _, v1 := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/v1=%v", name, v1), func(t *testing.T) {
				head, message := decodeFrame([]byte(input), v1)
				if message != nil || head != nil {
					t.Errorf("decodeFrame(%q) = %v, %#v, want nothing", input, head, message)
				}
			})
		}
	}
	if head, message := decodeFrame(nil, false); head != nil || message != nil {
		t.Errorf("decodeFrame(nil) = %v, %#v", head, message)
	}
}

func TestDecodeFrameUnknownAndBrokenFrames(t *testing.T) {
	t.Run("a new type is an UnknownFrame without an error", func(t *testing.T) {
		input := `{"type":"brand_new","x":1}`
		_, message := decodeFrame([]byte(input), false)
		unknown, ok := message.(*UnknownFrame)
		if !ok {
			t.Fatalf("message = %#v", message)
		}
		if unknown.Type != "brand_new" || unknown.Err != nil || string(unknown.Raw()) != input || unknown.MessageType() != "brand_new" {
			t.Errorf("unknown = %+v", unknown)
		}
	})
	t.Run("an empty object", func(t *testing.T) {
		_, message := decodeFrame([]byte(`{}`), false)
		unknown, ok := message.(*UnknownFrame)
		if !ok || unknown.Type != "" || unknown.Err != nil || string(unknown.Raw()) != "{}" {
			t.Errorf("message = %#v", message)
		}
	})
	t.Run("a payload of the wrong shape", func(t *testing.T) {
		input := `{"meta":{"type":"market_price"},"data":"oops"}`
		_, message := decodeFrame([]byte(input), false)
		unknown, ok := message.(*UnknownFrame)
		if !ok {
			t.Fatalf("message = %#v", message)
		}
		if unknown.Err == nil || unknown.Type != "market_price" || string(unknown.Raw()) != input {
			t.Errorf("unknown = %+v", unknown)
		}
	})
	t.Run("a header field of the wrong type", func(t *testing.T) {
		input := `{"type":"subscribed","id":7}`
		head, message := decodeFrame([]byte(input), false)
		unknown, ok := message.(*UnknownFrame)
		if !ok {
			t.Fatalf("message = %#v", message)
		}
		if unknown.Err == nil || unknown.Type != "subscribed" || string(unknown.Raw()) != input {
			t.Errorf("unknown = %+v", unknown)
		}
		var typeErr *json.UnmarshalTypeError
		if !errors.As(unknown.Err, &typeErr) {
			t.Errorf("Err = %v (%T), want a *json.UnmarshalTypeError", unknown.Err, unknown.Err)
		}
		if head == nil {
			t.Errorf("no head was returned for a frame that could be partly read")
		}
	})
	t.Run("a delta whose inner type is unknown", func(t *testing.T) {
		input := `{"type":"delta","id":"x","sub_sequence":1,"data":{"meta":{"type":"mystery"},"data":{}}}`
		_, message := decodeFrame([]byte(input), false)
		unknown, ok := message.(*UnknownFrame)
		if !ok || unknown.Type != "delta" || unknown.Err != nil {
			t.Errorf("message = %#v", message)
		}
	})
	t.Run("a delta whose data is not an object", func(t *testing.T) {
		_, message := decodeFrame([]byte(`{"type":"delta","id":"x","data":"oops"}`), false)
		unknown, ok := message.(*UnknownFrame)
		if !ok || unknown.Err == nil || unknown.Type != "delta" {
			t.Errorf("message = %#v", message)
		}
	})
	t.Run("a delta whose payload is of the wrong shape", func(t *testing.T) {
		_, message := decodeFrame([]byte(`{"type":"delta","id":"x","data":{"meta":{"type":"play"},"data":"oops"}}`), false)
		unknown, ok := message.(*UnknownFrame)
		if !ok || unknown.Err == nil || unknown.Type != "delta" {
			t.Errorf("message = %#v", message)
		}
	})
	t.Run("a snapshot of an unknown kind", func(t *testing.T) {
		input := `{"type":"snapshot","id":"x","snapshot_type":"nope","data":{}}`
		_, message := decodeFrame([]byte(input), false)
		unknown, ok := message.(*UnknownFrame)
		if !ok || unknown.Type != "snapshot" || unknown.Err != nil || string(unknown.Raw()) != input {
			t.Errorf("message = %#v", message)
		}
	})
	t.Run("a snapshot without a kind", func(t *testing.T) {
		_, message := decodeFrame([]byte(`{"type":"snapshot","id":"x","data":{}}`), false)
		if unknown, ok := message.(*UnknownFrame); !ok || unknown.Type != "snapshot" {
			t.Errorf("message = %#v", message)
		}
	})
}

func TestDecodeFrameV1Fallback(t *testing.T) {
	line := `{"meta":{"type":"moneyline","version":"v1"},"data":{"moneyline_away":"-107"}}`
	if _, message := decodeFrame([]byte(line), true); message == nil {
		t.Fatal("no message")
	} else if m, ok := message.(*V1LineMessage); !ok || m.MessageType() != "moneyline" || m.Meta.Version != "v1" || m.Data.GetMoneylineAway() != "-107" {
		t.Errorf("v1 message = %#v", message)
	}
	if _, message := decodeFrame([]byte(line), false); !isUnknown(message, "moneyline") {
		t.Errorf("a line change on a stream that is not V1 = %#v, want an UnknownFrame", message)
	}
	// Only a frame with no type of its own and a meta type is a line change.
	for name, input := range map[string]string{
		"a type of its own": `{"type":"brand_new","meta":{"type":"moneyline"},"data":{}}`,
		"an empty object":   `{}`,
		"an empty meta":     `{"meta":{},"data":{}}`,
		"no meta":           `{"data":{}}`,
	} {
		_, message := decodeFrame([]byte(input), true)
		if _, ok := message.(*UnknownFrame); !ok {
			t.Errorf("%s: message = %#v, want an UnknownFrame", name, message)
		}
	}
	// A line change whose data is of the wrong shape is reported with its type.
	_, message := decodeFrame([]byte(`{"meta":{"type":"moneyline"},"data":"oops"}`), true)
	if unknown, ok := message.(*UnknownFrame); !ok || unknown.Err == nil || unknown.Type != "moneyline" {
		t.Errorf("message = %#v", message)
	}
}

func isUnknown(message StreamMessage, messageType string) bool {
	unknown, ok := message.(*UnknownFrame)
	return ok && unknown.Type == messageType && unknown.Err == nil
}

func TestDecodeFrameDeltaLastIDAsANumber(t *testing.T) {
	cases := map[string]string{
		"a number":                `{"type":"snapshot_complete","id":"x","delta_last_id":8568710041}`,
		"a number in a delta":     `{"type":"delta","id":"x","sub_sequence":1,"delta_last_id":8568710041,"data":{"meta":{"type":"market_price"},"data":{}}}`,
		"a number in a snapshot":  `{"type":"snapshot","snapshot_type":"events","id":"x","delta_last_id":8568710041,"data":{}}`,
		"a string":                `{"type":"snapshot_complete","id":"x","delta_last_id":"8568710041"}`,
		"a number the frame sets": `{"type":"delta","id":"x","delta_last_id":8568710041,"data":{"meta":{"type":"score"},"data":{}}}`,
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			head, message := decodeFrame([]byte(input), false)
			if head == nil || message == nil {
				t.Fatalf("no message")
			}
			if got := string(head.DeltaLastID); got != "8568710041" {
				t.Errorf("head.DeltaLastID = %q", got)
			}
			var got string
			switch m := message.(type) {
			case *SnapshotCompleteFrame:
				got = m.DeltaLastID
			case *MarketPriceDelta:
				got = m.DeltaLastID
			case *ScoreDelta:
				got = m.DeltaLastID
			case *EventsSnapshotFrame:
				got = m.DeltaLastID
			default:
				t.Fatalf("message = %#v", message)
			}
			if got != "8568710041" {
				t.Errorf("DeltaLastID = %q, want its digits", got)
			}
		})
	}
	t.Run("digits past 2^53 stay exact", func(t *testing.T) {
		_, message := decodeFrame([]byte(`{"type":"snapshot_complete","id":"x","delta_last_id":9007199254740993}`), false)
		if m, ok := message.(*SnapshotCompleteFrame); !ok || m.DeltaLastID != "9007199254740993" {
			t.Errorf("message = %#v", message)
		}
	})
}

func TestDecodeFrameWithoutData(t *testing.T) {
	for _, kind := range []string{"market_price", "score", "play", "game_stats", "heartbeat", "usage"} {
		for name, input := range map[string]string{
			"no data":   fmt.Sprintf(`{"meta":{"type":%q}}`, kind),
			"null data": fmt.Sprintf(`{"meta":{"type":%q},"data":null}`, kind),
		} {
			t.Run(kind+"/"+name, func(t *testing.T) {
				_, message := decodeFrame([]byte(input), false)
				if message == nil || message.MessageType() != kind {
					t.Fatalf("message = %#v", message)
				}
				data := reflect.ValueOf(message).Elem().FieldByName("Data")
				if !data.IsValid() || data.IsNil() {
					t.Fatalf("Data is missing or nil on %T", message)
				}
				encoded, err := json.Marshal(data.Interface())
				if err != nil || string(encoded) != "{}" {
					t.Errorf("Data marshals to %s (%v), want {}", encoded, err)
				}
			})
		}
	}
}

func TestDecodeFrameHeartbeatWithoutMeta(t *testing.T) {
	_, message := decodeFrame([]byte(`{"type":"heartbeat"}`), false)
	beat, ok := message.(*HeartbeatMessage)
	if !ok {
		t.Fatalf("message = %#v", message)
	}
	if beat.Meta.Type != "heartbeat" || beat.Meta.Version != "" || beat.Meta.Timestamp != 0 {
		t.Errorf("Meta = %+v, want only the type", beat.Meta)
	}
	if beat.Data == nil || beat.MessageType() != "heartbeat" || string(beat.Raw()) != `{"type":"heartbeat"}` {
		t.Errorf("heartbeat = %#v", beat)
	}
}
