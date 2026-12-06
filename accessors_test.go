package therundown

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestAccessorsOnNilReceivers(t *testing.T) {
	t.Run("a chain from a nil event gives zero values", func(t *testing.T) {
		var e *Event
		if got := e.GetScore().GetScoreHome(); got != 0 {
			t.Errorf("score home = %d", got)
		}
		if got := e.GetScore().GetVenueName(); got != "" {
			t.Errorf("venue = %q", got)
		}
		if got := e.GetScore().GetScoreHomeByPeriod(); got != nil {
			t.Errorf("by period = %v", got)
		}
		if got := e.GetAffiliateSourceIDs(); got != nil {
			t.Errorf("map = %v", got)
		}
		if got := e.GetTeams(); got != nil {
			t.Errorf("teams = %v", got)
		}
		if got := e.GetEventID(); got != "" {
			t.Errorf("event id = %q", got)
		}
		if got := e.GetSportID(); got != 0 {
			t.Errorf("sport id = %d", got)
		}
	})
	t.Run("a deeper chain through nil pointers", func(t *testing.T) {
		var resp *EventsResponse
		if got := resp.GetEvents(); got != nil {
			t.Errorf("events = %v", got)
		}
		var first *Event
		if len(resp.GetEvents()) > 0 {
			first = resp.GetEvents()[0]
		}
		if got := first.GetScore().GetEventStatus(); got != "" {
			t.Errorf("status = %q", got)
		}
		var fr *FuturesEventsResponse
		if got := fr.GetMeta().GetNextCursor(); got != "" {
			t.Errorf("next cursor = %q", got)
		}
		if got := fr.GetMeta().GetDeltaLastID(); got != "" {
			t.Errorf("delta id = %q", got)
		}
		var pr *PromotionsResponse
		if got := pr.GetNextCursor(); got != "" || pr.GetPromotions() != nil {
			t.Errorf("promotions response = %q, %v", got, pr.GetPromotions())
		}
	})
	t.Run("a price accessor on a nil line", func(t *testing.T) {
		var line *MarketLinePriceResponse
		if line.GetPrice() != "" || line.GetPriceDelta() != 0 || line.GetIsMainLine() || line.GetID() != "" {
			t.Error("a nil line returned a non-zero value")
		}
	})
	t.Run("an empty event has zero values everywhere", func(t *testing.T) {
		e := &Event{}
		if e.GetScore() != nil || e.GetScore().GetScoreAway() != 0 || e.GetSportID() != 0 || e.GetEventID() != "" {
			t.Error("unset fields gave non-zero values")
		}
		if e.GetTeams() != nil || e.GetAffiliateSourceIDs() != nil {
			t.Error("unset collections were not nil")
		}
	})
}

func TestAccessorsReturnSetValues(t *testing.T) {
	var e Event
	body := `{
		"event_id": "evt-9",
		"sport_id": 4,
		"score": {
			"score_home": 101,
			"score_away": 99,
			"venue_name": "The Arena",
			"is_clock_running": true,
			"score_home_by_period": [25, 26, 25, 25],
			"event_status": "STATUS_FINAL"
		},
		"teams": [{"team_id": 1, "name": "Hawks"}, {"team_id": 2, "name": "Celtics"}],
		"affiliate_source_ids": {"19": "dk-1", "23": "fd-2"}
	}`
	if err := json.Unmarshal([]byte(body), &e); err != nil {
		t.Fatal(err)
	}
	t.Run("a string", func(t *testing.T) {
		if got := e.GetEventID(); got != "evt-9" {
			t.Errorf("event id = %q", got)
		}
		if got := e.GetScore().GetVenueName(); got != "The Arena" {
			t.Errorf("venue = %q", got)
		}
	})
	t.Run("an integer", func(t *testing.T) {
		if e.GetSportID() != 4 || e.GetScore().GetScoreHome() != 101 || e.GetScore().GetScoreAway() != 99 {
			t.Errorf("sport %d, score %d-%d", e.GetSportID(), e.GetScore().GetScoreHome(), e.GetScore().GetScoreAway())
		}
	})
	t.Run("a bool", func(t *testing.T) {
		if !e.GetScore().GetIsClockRunning() {
			t.Error("is_clock_running = false")
		}
	})
	t.Run("a list", func(t *testing.T) {
		if got := e.GetScore().GetScoreHomeByPeriod(); !reflect.DeepEqual(got, []int64{25, 26, 25, 25}) {
			t.Errorf("by period = %v", got)
		}
	})
	t.Run("a map", func(t *testing.T) {
		if got := e.GetAffiliateSourceIDs(); !reflect.DeepEqual(got, map[string]string{"19": "dk-1", "23": "fd-2"}) {
			t.Errorf("map = %v", got)
		}
	})
	t.Run("a nested object and a list of objects", func(t *testing.T) {
		if e.GetScore() == nil || e.GetScore().GetEventStatus() != "STATUS_FINAL" {
			t.Errorf("score = %+v", e.GetScore())
		}
		teams := e.GetTeams()
		if len(teams) != 2 || teams[0].GetName() != "Hawks" || teams[1].GetName() != "Celtics" || teams[1].GetTeamID() != 2 {
			t.Errorf("teams = %+v", teams)
		}
	})
	t.Run("a float and a NumberOrString", func(t *testing.T) {
		var line MarketLinePriceResponse
		if err := json.Unmarshal([]byte(`{"price":"10/11","price_delta":-2.5,"is_main_line":false}`), &line); err != nil {
			t.Fatal(err)
		}
		if line.GetPrice() != "10/11" || line.GetPriceDelta() != -2.5 || line.GetIsMainLine() {
			t.Errorf("line = price %q delta %v main %v", line.GetPrice(), line.GetPriceDelta(), line.GetIsMainLine())
		}
	})
	t.Run("an IntOrString and a response-level list", func(t *testing.T) {
		var resp FuturesEventsResponse
		if err := json.Unmarshal([]byte(`{"meta":{"delta_last_id":123,"next_cursor":"nc","count":2,"has_more":true},"events":[{"event_id":"f1"},{"event_id":"f2"}]}`), &resp); err != nil {
			t.Fatal(err)
		}
		if resp.GetMeta().GetDeltaLastID() != "123" || resp.GetMeta().GetNextCursor() != "nc" || resp.GetMeta().GetCount() != 2 || !resp.GetMeta().GetHasMore() {
			t.Errorf("meta = %+v", resp.GetMeta())
		}
		if len(resp.GetEvents()) != 2 || resp.GetEvents()[1].GetEventID() != "f2" {
			t.Errorf("events = %+v", resp.GetEvents())
		}
	})
	t.Run("an explicit zero is a set value", func(t *testing.T) {
		var s Score
		if err := json.Unmarshal([]byte(`{"score_home":0,"is_clock_running":false}`), &s); err != nil {
			t.Fatal(err)
		}
		if s.ScoreHome == nil || *s.ScoreHome != 0 || s.GetScoreHome() != 0 {
			t.Errorf("score home = %v", s.ScoreHome)
		}
		if s.IsClockRunning == nil || s.GetIsClockRunning() {
			t.Errorf("is_clock_running = %v", s.IsClockRunning)
		}
	})
}

// TestEveryAccessorIsNilSafe calls every Get method of a set of models on a nil receiver and on
// an empty value. None may panic, and none may return a non-zero value.
func TestEveryAccessorIsNilSafe(t *testing.T) {
	models := []any{
		(*Event)(nil), (*Score)(nil), (*Schedule)(nil), (*TeamNormalized)(nil),
		(*MarketLinePriceResponse)(nil), (*MarketResponse)(nil), (*EventsResponse)(nil),
		(*FuturesMeta)(nil), (*FuturesEvent)(nil), (*FuturesEventsResponse)(nil),
		(*Promotion)(nil), (*PromotionsResponse)(nil), (*ScheduledEvent)(nil), (*ScheduleResponse)(nil),
		(*Sport)(nil), (*SportsResponse)(nil), (*ParlayBookResponse)(nil), (*PublicOddsResponse)(nil),
		(*AffiliatesResponse)(nil), (*V1Event)(nil), (*V1EventsResponse)(nil),
	}
	for _, m := range models {
		typ := reflect.TypeOf(m)
		t.Run(strings.TrimPrefix(typ.String(), "*therundown."), func(t *testing.T) {
			getters := 0
			for i := 0; i < typ.NumMethod(); i++ {
				method := typ.Method(i)
				if !strings.HasPrefix(method.Name, "Get") || method.Type.NumIn() != 1 {
					continue
				}
				getters++
				for label, receiver := range map[string]reflect.Value{
					"nil":   reflect.Zero(typ),
					"empty": reflect.New(typ.Elem()),
				} {
					out := method.Func.Call([]reflect.Value{receiver})
					if len(out) != 1 {
						t.Errorf("%s on %s returned %d values", method.Name, label, len(out))
						continue
					}
					if !out[0].IsZero() {
						t.Errorf("%s on %s receiver = %v, want the zero value", method.Name, label, out[0])
					}
				}
			}
			if getters == 0 {
				t.Errorf("%s has no accessors", typ)
			}
		})
	}
}
