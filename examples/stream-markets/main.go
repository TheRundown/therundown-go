// Command stream-markets prints the first ten price changes from the markets stream.
package main

import (
	"context"
	"fmt"
	"log"

	therundown "github.com/TheRundown/therundown-go/v2"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	client := therundown.NewClient()

	stream, err := client.Stream.Markets(ctx, &therundown.MarketsStreamParams{
		SportIDs:  []int64{2, 4},
		MarketIDs: []int64{1, 2, 3},
		MainLine:  true,
	})
	if err != nil {
		return err
	}
	defer stream.Close()

	count := 0
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			return err
		}
		if price, ok := message.(*therundown.MarketPriceMessage); ok {
			update := price.Data
			shown := update.GetPrice()
			if update.GetClosedAt() != "" {
				shown = "closed" // a closed line keeps its last price
			}
			fmt.Println(update.GetEventID(), update.GetMarketID(), update.GetAffiliateID(), update.GetLine(), shown)
			count++
			if count == 10 {
				break
			}
		}
	}
	return nil
}
