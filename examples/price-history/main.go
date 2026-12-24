// Command price-history prints the recent price changes of one game's moneyline at one
// sportsbook.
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
	const offset = 300 // minutes behind UTC: US Eastern standard time
	today := time.Now().UTC().Add(-offset * time.Minute).Format(time.DateOnly)

	schedule, _, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
		Offset:    therundown.Int64(offset),
		MarketIDs: []int64{1},
		MainLine:  therundown.Bool(true),
	})
	if err != nil {
		return err
	}
	if len(schedule.GetEvents()) == 0 {
		fmt.Println("no games today")
		return nil
	}

	history, _, err := client.Markets.History(ctx, schedule.GetEvents()[0].GetEventID(), &therundown.MarketsHistoryParams{
		MarketIDs:    []int64{1},
		AffiliateIDs: []int64{19},
		Limit:        therundown.Int64(20),
	})
	if err != nil {
		return err
	}
	for _, change := range history.GetHistory() {
		fmt.Println(change.GetUpdatedAt(), change.GetLine(), change.GetPrice())
	}
	return nil
}
