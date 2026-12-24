// Command retries changes the retry and timeout settings, for the client and for one call.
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
	client := therundown.NewClient(
		therundown.WithMaxRetries(4),
		therundown.WithTimeout(10*time.Second),
		therundown.WithRetry(therundown.RetryConfig{InitialDelay: 250 * time.Millisecond, MaxDelay: 4 * time.Second}),
	)

	// For one call:
	_, resp, err := client.Sports.Dates(ctx, 4, nil, therundown.WithMaxRetries(0), therundown.WithTimeout(5*time.Second))
	if err != nil {
		return err
	}
	fmt.Println(resp.Retries) // how many retries this response took

	// A context bounds the whole call, retries and waits included.
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	sports, _, err := client.Sports.List(ctx)
	if err != nil {
		return err
	}
	fmt.Println(len(sports.GetSports()), "sports")
	return nil
}
