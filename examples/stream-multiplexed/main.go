// Command stream-multiplexed opens one connection with two subscriptions: scores with a
// snapshot of the current state, and price changes.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	therundown "github.com/TheRundown/therundown-go/v2"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	client := therundown.NewClient()

	stream, err := client.Stream.Multiplexed(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()

	const offset = 300 // minutes behind UTC: US Eastern standard time
	today := time.Now().UTC().Add(-offset * time.Minute).Format(time.DateOnly)
	_, err = stream.Subscribe(ctx, therundown.ChannelScores, &therundown.SubscriptionParams{
		SportIDs: []int64{4},
		Date:     today,
		Offset:   therundown.Int64(offset),
		Snapshot: true,
	})
	if err != nil {
		return err
	}
	_, err = stream.Subscribe(ctx, therundown.ChannelMarkets, &therundown.SubscriptionParams{
		SportIDs:  []int64{4},
		MarketIDs: []int64{1, 2, 3},
		MainLine:  true,
	})
	if err != nil {
		return err
	}

	updates := 0
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			return err
		}
		switch m := message.(type) {
		case *therundown.EventsSnapshotFrame:
			fmt.Println("snapshot:", len(m.Data.GetEvents()), "events")
		case *therundown.ScoreDelta:
			fmt.Println("score:", m.Data.GetEventID(), m.Data.GetScoreAway(), m.Data.GetScoreHome(), m.Data.GetDisplayClock())
		case *therundown.MarketPriceDelta:
			shown := m.Data.GetPrice()
			if m.Data.GetClosedAt() != "" {
				shown = "closed" // a closed line keeps its last price
			}
			fmt.Println("price:", m.Data.GetEventID(), m.Data.GetMarketID(), m.Data.GetLine(), shown)
			updates++
			if updates == 10 {
				return nil
			}
		}
	}
	return nil
}
