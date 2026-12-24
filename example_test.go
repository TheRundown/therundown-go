package therundown_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	therundown "github.com/TheRundown/therundown-go/v2"
)

// Today's NBA games with the main moneyline from every sportsbook.
func Example() {
	client := therundown.NewClient() // reads THERUNDOWN_API_KEY
	ctx := context.Background()

	const offset = 300 // minutes behind UTC: US Eastern standard time
	today := time.Now().UTC().Add(-offset * time.Minute).Format(time.DateOnly)
	result, resp, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
		Offset:    therundown.Int64(offset),
		MarketIDs: []int64{1},
		MainLine:  therundown.Bool(true),
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, event := range result.GetEvents() {
		fmt.Println(event.GetEventID(), event.GetEventDate(), event.GetScore().GetEventStatus())
	}
	if used, ok := resp.DataPoints(); ok {
		fmt.Println("data points used:", used)
	}
}

// Options set the key, the timeout and the retries of a client.
func ExampleNewClient() {
	client := therundown.NewClient(
		therundown.WithAPIKey("your-api-key"),
		therundown.WithTimeout(10*time.Second),
		therundown.WithMaxRetries(4),
	)
	fmt.Println(client.HasAPIKey())
	// Output: true
}

// An option given to a method applies to that one call.
func ExampleWithTimeout() {
	client := therundown.NewClient()
	ctx := context.Background()

	dates, _, err := client.Sports.Dates(ctx, 4, nil, therundown.WithTimeout(5*time.Second), therundown.WithMaxRetries(0))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(dates.GetDates()), "dates")
}

// errors.Is tells the kinds of failure apart, and errors.As gives the details.
func ExampleAPIError() {
	client := therundown.NewClient()
	ctx := context.Background()

	_, _, err := client.Events.Get(ctx, "not-a-real-event-id", nil)

	var apiErr *therundown.APIError
	switch {
	case errors.Is(err, therundown.ErrAuthentication):
		fmt.Println("check the API key")
	case errors.Is(err, therundown.ErrRateLimit) && errors.As(err, &apiErr):
		fmt.Println("limit reached; retry after", apiErr.RetryAfter)
	case errors.As(err, &apiErr):
		fmt.Println(apiErr.StatusCode, apiErr.Message, apiErr.RequestID)
	case err != nil:
		fmt.Println("no response:", err)
	}
}

// An All method returns an iterator that fetches the pages as the loop goes.
func ExampleFuturesService_ListAll() {
	client := therundown.NewClient()
	ctx := context.Background()

	params := &therundown.FuturesListParams{Limit: therundown.Int64(25)}
	for competition, err := range client.Futures.ListAll(ctx, 2, params) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(competition.GetEventID(), competition.GetEventDate(), len(competition.GetMarkets()), "markets")
	}
}

// Load prices once, then ask for what changed since with the cursor of the first response.
func ExampleMarketsService_Delta() {
	client := therundown.NewClient()
	ctx := context.Background()

	const offset = 300 // minutes behind UTC: US Eastern standard time
	today := time.Now().UTC().Add(-offset * time.Minute).Format(time.DateOnly)
	snapshot, _, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
		Offset:    therundown.Int64(offset),
		MarketIDs: []int64{1, 2, 3},
	})
	if err != nil {
		log.Fatal(err)
	}
	meta := snapshot.GetMeta()

	changes, _, err := client.Markets.Delta(ctx, meta.GetDeltaLastID().String(), &therundown.MarketsDeltaParams{
		SportID:                  therundown.Int64(4),
		MarketIDs:                []int64{1, 2, 3},
		AffiliateVisibilityToken: meta.GetAffiliateVisibilityToken(),
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, change := range changes.GetDeltas() {
		shown := change.GetPrice()
		if change.GetClosedAt() != "" {
			shown = "closed" // a closed line keeps its last price
		}
		fmt.Println(change.GetEventID(), change.GetLine(), change.GetPreviousPrice(), "->", shown)
	}
	fmt.Println("more waiting:", changes.GetMeta().GetHasMore())
}

// The markets stream delivers one message per price change.
func ExampleStreamService_Markets() {
	client := therundown.NewClient()
	ctx := context.Background()

	stream, err := client.Stream.Markets(ctx, &therundown.MarketsStreamParams{
		SportIDs:  []int64{4},
		MarketIDs: []int64{1, 2, 3},
		MainLine:  true,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Close()

	for message, err := range stream.Messages(ctx) {
		if err != nil {
			log.Print(err)
			return
		}
		if price, ok := message.(*therundown.MarketPriceMessage); ok {
			shown := price.Data.GetPrice()
			if price.Data.GetClosedAt() != "" {
				shown = "closed" // a closed line keeps its last price
			}
			fmt.Println(price.Data.GetEventID(), price.Data.GetLine(), shown)
		}
	}
}

// One connection carries several subscriptions. A type switch tells the messages apart.
func ExampleStreamService_Multiplexed() {
	client := therundown.NewClient()
	ctx := context.Background()

	stream, err := client.Stream.Multiplexed(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Close()

	const offset = 300 // minutes behind UTC: US Eastern standard time
	today := time.Now().UTC().Add(-offset * time.Minute).Format(time.DateOnly)
	scores, err := stream.Subscribe(ctx, therundown.ChannelScores, &therundown.SubscriptionParams{
		SportIDs: []int64{4},
		Date:     today,
		Offset:   therundown.Int64(offset),
		Snapshot: true,
	})
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Println("subscribed as", scores.ID)

	for message, err := range stream.Messages(ctx) {
		if err != nil {
			log.Print(err)
			return
		}
		switch m := message.(type) {
		case *therundown.EventsSnapshotFrame:
			fmt.Println("snapshot:", len(m.Data.GetEvents()), "events")
		case *therundown.ScoreDelta:
			fmt.Println("score:", m.Data.GetEventID(), m.Data.GetScoreAway(), m.Data.GetScoreHome())
		}
	}
}

// A stream reports gaps and connection changes through options.
func ExampleOnStreamGap() {
	client := therundown.NewClient()
	ctx := context.Background()

	var stream *therundown.MultiplexedStream
	stream, err := client.Stream.Multiplexed(ctx,
		therundown.OnStreamGap(func(gap therundown.StreamGap) {
			// Updates were skipped: ask the server to send the current state again.
			if err := stream.Resync(gap.ID, nil); err != nil {
				log.Print(err)
			}
		}),
		therundown.OnStreamClose(func(info therundown.StreamCloseInfo) {
			log.Printf("connection closed (%d); reconnecting: %v", info.Code, info.WillReconnect)
		}),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Close()
}

// Do reaches an API path the package has no method for yet.
func ExampleClient_Do() {
	client := therundown.NewClient()
	ctx := context.Background()

	var out struct {
		Sports []struct {
			SportID   int64  `json:"sport_id"`
			SportName string `json:"sport_name"`
		} `json:"sports"`
	}
	if _, err := client.Do(ctx, "GET", "/api/v2/sports", nil, &out); err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(out.Sports), "sports")
}
