// Command best-line prints the best available moneyline price for an upcoming game, across
// sportsbooks.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	therundown "github.com/TheRundown/therundown-go"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	client := therundown.NewClient()
	today := time.Now().Format(time.DateOnly)

	schedule, _, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
		MarketIDs:   []int64{1},
		MainLine:    therundown.Bool(true),
		EventStatus: []string{"STATUS_SCHEDULED"},
	})
	if err != nil {
		return err
	}
	if len(schedule.GetEvents()) == 0 {
		fmt.Println("no upcoming games today")
		return nil
	}

	best, _, err := client.Odds.BestLineForEvent(ctx, schedule.GetEvents()[0].GetEventID(), 1, nil)
	if err != nil {
		return err
	}
	fmt.Println("best:", best.GetBest().GetPrice(), "at", best.GetBest().GetAffiliateName())
	for _, price := range best.GetAll() {
		fmt.Println(price.GetAffiliateName(), price.GetPrice(), price.GetUpdatedAt())
	}
	return nil
}
