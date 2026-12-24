// Command responses shows what comes back from a call: the typed result and the facts about
// the HTTP response.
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

	result, resp, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
		Offset:    therundown.Int64(offset),
		MarketIDs: []int64{1},
		MainLine:  therundown.Bool(true),
	})
	if err != nil {
		return err
	}

	fmt.Println(len(result.GetEvents()), "events")
	fmt.Println(resp.StatusCode)  // 200
	fmt.Println(resp.RequestID()) // an id to quote to support
	fmt.Println(resp.Tier())      // your plan
	if used, ok := resp.DataPoints(); ok {
		fmt.Println(used) // data points this call used
	}
	remaining, _ := resp.DataPointsRemaining()
	limit, _ := resp.DataPointsLimit()
	fmt.Println(remaining, "of", limit, "left this", resp.DataPointsPeriod())
	if perSecond, ok := resp.RateLimit(); ok {
		fmt.Println(perSecond) // requests per second for your key
	}
	fmt.Println(resp.Header.Get("Content-Type")) // every header is available
	fmt.Println(len(resp.Body), "bytes of JSON") // the response body as it arrived

	// Fields are pointers, and the Get methods are safe on nil.
	for _, event := range result.GetEvents() {
		score := event.GetScore()
		fmt.Println(event.GetEventID(), score.GetEventStatus(), score.GetScoreAway(), score.GetScoreHome())
		if score != nil && score.ScoreHome == nil {
			fmt.Println("  no home score yet")
		}
	}
	return nil
}
