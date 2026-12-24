// Command best-line prints the best available moneyline price on the home team of an upcoming
// game, across sportsbooks.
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
		Offset:      therundown.Int64(offset),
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

	event := schedule.GetEvents()[0]
	var home *therundown.TeamNormalized
	for _, team := range event.GetTeams() {
		if team.GetIsHome() {
			home = team
		}
	}

	// Without ParticipantID both teams are ranked together.
	best, _, err := client.Odds.BestLineForEvent(ctx, event.GetEventID(), 1, &therundown.OddsBestLineForEventParams{
		ParticipantID: therundown.Int64(home.GetTeamID()),
	})
	if err != nil {
		return err
	}
	fmt.Println("best on", home.GetName(), best.GetBest().GetPrice(), "at", best.GetBest().GetAffiliateName())
	for _, price := range best.GetAll() {
		fmt.Println(price.GetAffiliateName(), price.GetPrice(), price.GetUpdatedAt())
	}
	return nil
}
