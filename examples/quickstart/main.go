// Command quickstart prints today's NBA games with the main moneyline, spread and total from
// two sportsbooks.
package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	therundown "github.com/TheRundown/therundown-go/v2"
)

func main() {
	client := therundown.NewClient() // reads THERUNDOWN_API_KEY
	ctx := context.Background()

	// Today's NBA games with moneyline, spread and total main lines from two sportsbooks.
	const offset = 300 // minutes behind UTC: US Eastern standard time
	today := time.Now().UTC().Add(-offset * time.Minute).Format(time.DateOnly)
	result, resp, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
		Offset:       therundown.Int64(offset),
		MarketIDs:    []int64{1, 2, 3},
		AffiliateIDs: []int64{19, 23},
		MainLine:     therundown.Bool(true),
	})
	if err != nil {
		log.Fatal(err)
	}

	for _, event := range result.GetEvents() {
		var away, home string
		for _, team := range event.GetTeams() {
			if team.GetIsAway() {
				away = team.GetName()
			}
			if team.GetIsHome() {
				home = team.GetName()
			}
		}
		fmt.Printf("%s at %s, %s\n", away, home, event.GetEventDate())

		for _, market := range event.GetMarkets() {
			for _, participant := range market.GetParticipants() {
				for _, line := range participant.GetLines() {
					selection := strings.TrimSpace(participant.GetName() + " " + line.GetValue())
					for affiliateID, price := range line.GetPrices() {
						fmt.Printf("  %s | %s | book %s: %s\n", market.GetName(), selection, affiliateID, price.GetPrice())
					}
				}
			}
		}
	}

	if used, ok := resp.DataPoints(); ok {
		fmt.Println("Data points used by this call:", used)
	}
}
