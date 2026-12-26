package therundown

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestAccessorsReturnSetValues(t *testing.T) {
	var e Event
	mustDecode(`{
		"event_id": "evt-9",
		"score": {"score_home": 101, "score_away": 0, "is_clock_running": true, "score_home_by_period": [25, 26]},
		"teams": [{"team_id": 1, "name": "Hawks"}, {"team_id": 2, "name": "Celtics"}],
		"affiliate_source_ids": {"19": "dk-1", "23": "fd-2"}
	}`, &e)
	score := e.GetScore()
	if e.GetEventID() != "evt-9" || score.GetScoreHome() != 101 || !score.GetIsClockRunning() {
		t.Errorf("event %q, home %d, clock running %v", e.GetEventID(), score.GetScoreHome(), score.GetIsClockRunning())
	}
	if score.ScoreAway == nil || score.GetScoreAway() != 0 {
		t.Errorf("score_away = %v, want an explicit zero to be a set value", score.ScoreAway)
	}
	if got := score.GetScoreHomeByPeriod(); !slices.Equal(got, []int64{25, 26}) {
		t.Errorf("by period = %v", got)
	}
	if got := e.GetAffiliateSourceIDs(); !maps.Equal(got, map[string]string{"19": "dk-1", "23": "fd-2"}) {
		t.Errorf("map = %v", got)
	}
	if teams := e.GetTeams(); len(teams) != 2 || teams[1].GetName() != "Celtics" {
		t.Errorf("teams = %+v", teams)
	}
}

func TestPlayerGameStatResponseDidNotPlay(t *testing.T) {
	var dnp PlayerGameStatResponse
	mustDecode(`{"did_not_play": true, "dnp_reason": "COACH'S DECISION", "stats": []}`, &dnp)
	if dnp.DidNotPlay == nil || !dnp.GetDidNotPlay() {
		t.Errorf("did_not_play = %v, want true", dnp.DidNotPlay)
	}
	if dnp.DnpReason == nil || dnp.GetDnpReason() != "COACH'S DECISION" {
		t.Errorf("dnp_reason = %v, want COACH'S DECISION", dnp.DnpReason)
	}
	var played PlayerGameStatResponse
	mustDecode(`{"stats": []}`, &played)
	if played.DidNotPlay != nil || played.GetDidNotPlay() || played.DnpReason != nil || played.GetDnpReason() != "" {
		t.Errorf("omitted fields = (%v, %v), want nil", played.DidNotPlay, played.DnpReason)
	}
}

// TestEveryAccessorIsNilSafe calls every Get method of a set of models on a nil receiver and on
// an empty value. None may panic, and none may return a non-zero value.
func TestEveryAccessorIsNilSafe(t *testing.T) {
	models := []any{
		(*Event)(nil), (*Score)(nil), (*Schedule)(nil), (*TeamNormalized)(nil),
		(*MarketLinePriceResponse)(nil), (*MarketResponse)(nil), (*EventsResponse)(nil),
		(*FuturesMeta)(nil), (*FuturesEvent)(nil), (*FuturesEventsResponse)(nil),
		(*PlayerGameStatResponse)(nil),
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
