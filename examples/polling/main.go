// Command polling loads prices once and then asks only for what changed since.
package main

import (
	"context"
	"errors"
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

	// Load today's NBA moneylines, spreads and totals once, and keep the cursor that comes with
	// them.
	snapshot, _, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
		Offset:    therundown.Int64(offset),
		MarketIDs: []int64{1, 2, 3},
	})
	if err != nil {
		return err
	}
	meta := snapshot.GetMeta()
	if meta.GetDeltaLastID() == "" {
		return errors.New("this response has no cursor")
	}

	// Later: what changed since the snapshot. This call takes market IDs as written, so 41, 42
	// and 43 add the live versions of the three markets.
	changes, _, err := client.Markets.Delta(ctx, meta.GetDeltaLastID().String(), &therundown.MarketsDeltaParams{
		SportID:                  therundown.Int64(4),
		MarketIDs:                []int64{1, 2, 3, 41, 42, 43},
		AffiliateVisibilityToken: meta.GetAffiliateVisibilityToken(),
	})
	if err != nil {
		return err
	}
	for i, change := range changes.GetDeltas() {
		if i == 10 {
			break
		}
		shown := change.GetPrice()
		if change.GetClosedAt() != "" {
			shown = "closed" // a closed line keeps its last price
		}
		fmt.Println(change.GetParticipantName(), change.GetLine(), change.GetPreviousPrice(), "->", shown)
	}
	fmt.Println("more waiting:", changes.GetMeta().GetHasMore())
	return nil
}
