//go:build live

// Live checks that call the real API. They only read data. The last one needs a plan with
// streams.
//
//	THERUNDOWN_API_KEY=... go test -tags live -run TestLive -count=1 .
package therundown_test

import (
	"context"
	"errors"
	"testing"
	"time"

	therundown "github.com/TheRundown/therundown-go/v2"
)

const (
	nfl = 2
	nba = 4
)

// ok returns the data of a call that must work.
func ok[T any](data T, _ *therundown.Response, err error) T {
	if err != nil {
		panic(err)
	}
	return data
}

// live returns a context that ends after a minute and a client with the key of the environment.
func live(t *testing.T, opts ...therundown.Option) (context.Context, *therundown.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx, therundown.NewClient(opts...)
}

// gameDay returns a date with NBA games.
func gameDay(ctx context.Context, client *therundown.Client) string {
	return ok(client.Sports.Dates(ctx, nba, nil)).GetDates()[0].String()[:10]
}

func TestLiveListsWithTheKeyInTheURL(t *testing.T) {
	ctx, client := live(t, therundown.WithQueryAuth())
	sports := ok(client.Sports.List(ctx)).GetSports()
	teams := ok(client.Sports.Teams(ctx, nba)).GetTeams()
	markets := ok(client.Markets.List(ctx, nil))
	books := ok(client.Reference.Affiliates(ctx, nil)).GetAffiliates()
	if len(sports) == 0 || len(teams) == 0 || len(markets) == 0 || len(books) == 0 {
		t.Errorf("%d sports, %d teams, %d markets, %d sportsbooks", len(sports), len(teams), len(markets), len(books))
	}
}

func TestLiveEventsTheirPricesAndTheChangesSince(t *testing.T) {
	ctx, client := live(t)
	events, resp, err := client.Events.List(ctx, nba, gameDay(ctx, client), &therundown.EventsListParams{
		MarketIDs: []int64{1, 2, 3},
		MainLine:  therundown.Bool(true),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, counted := resp.DataPoints(); !counted || resp.RequestID() == "" {
		t.Errorf("the data points or the request ID %q are missing", resp.RequestID())
	}
	if len(events.GetEvents()) == 0 {
		t.Error("no events on a game day")
	}
	for _, event := range events.GetEvents() {
		if event.GetSportID() != nba {
			t.Errorf("event %s has sport %d", event.GetEventID(), event.GetSportID())
		}
	}
	ok(client.Markets.Delta(ctx, events.GetMeta().GetDeltaLastID().String(), nil))
}

func TestLiveFuturesPageByPage(t *testing.T) {
	ctx, client := live(t)
	seen := map[string]bool{}
	for competition, err := range client.Futures.ListAll(ctx, nfl, &therundown.FuturesListParams{Limit: therundown.Int64(5)}) {
		if err != nil {
			t.Fatal(err)
		}
		id := competition.GetEventID()
		if id == "" || seen[id] {
			t.Errorf("the ID %q is empty or repeated", id)
		}
		seen[id] = true
		if len(seen) == 12 {
			break
		}
	}
	if len(seen) <= 5 {
		t.Errorf("one page only: %v", seen)
	}
}

func TestLiveErrors(t *testing.T) {
	ctx, client := live(t)
	_, _, err := therundown.NewClient(therundown.WithAPIKey("not-a-real-key")).Events.Get(ctx, "evt-1", nil)
	if !errors.Is(err, therundown.ErrAuthentication) {
		t.Errorf("a wrong key gives %v", err)
	}
	_, _, err = client.Events.Get(ctx, "no-such-event", nil)
	var apiErr *therundown.APIError
	if !errors.As(err, &apiErr) || (apiErr.StatusCode != 400 && apiErr.StatusCode != 404) || apiErr.RequestID == "" {
		t.Errorf("an unknown event gives %v", err)
	}
}

// One after the other, because a plan may allow only one open stream.
func TestLiveStreams(t *testing.T) {
	ctx, client := live(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	stream, err := client.Stream.Markets(ctx, nil)
	must(err)
	message, err := stream.Next(ctx)
	must(err)
	if _, price := message.(*therundown.MarketPriceMessage); !price || stream.State() != therundown.StreamOpen {
		t.Errorf("the first message is a %T and the stream is %s", message, stream.State())
	}
	must(stream.Close())
	if stream.State() != therundown.StreamClosed {
		t.Errorf("the stream is %s after Close", stream.State())
	}

	stream, err = client.Stream.V1(ctx, nil)
	must(err)
	message, err = stream.Next(ctx)
	must(err)
	if _, unknown := message.(*therundown.UnknownFrame); unknown {
		t.Errorf("unknown V1 message of type %q", message.MessageType())
	}
	must(stream.Close())

	all, err := client.Stream.Multiplexed(ctx)
	must(err)
	defer all.Close()
	_, err = all.Subscribe(ctx, therundown.ChannelScores, &therundown.SubscriptionParams{
		SportIDs: []int64{nba},
		Date:     gameDay(ctx, client),
		Snapshot: true,
	})
	must(err)
	for events := 0; ; {
		message, err := all.Next(ctx)
		must(err)
		switch message.(type) {
		case *therundown.EventsSnapshotFrame:
			events++
		case *therundown.SnapshotCompleteFrame:
			if events == 0 {
				t.Error("the snapshot has no events")
			}
			return
		case *therundown.UnknownFrame:
			t.Errorf("unknown frame of type %q", message.MessageType())
		}
	}
}
