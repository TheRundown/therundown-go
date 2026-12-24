// Command pagination walks every page of a list that pages.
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

	// Every NFL futures competition, fetched 25 at a time.
	params := &therundown.FuturesListParams{Limit: therundown.Int64(25)}
	for competition, err := range client.Futures.ListAll(ctx, 2, params) {
		if err != nil {
			return err
		}
		fmt.Println(competition.GetEventID(), competition.GetEventDate(), len(competition.GetMarkets()), "markets")
	}
	return nil
}
