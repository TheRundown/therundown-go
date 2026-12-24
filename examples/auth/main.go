// Command auth shows the ways to give the client an API key.
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	therundown "github.com/TheRundown/therundown-go/v2"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	// Pass the key yourself, for example from your own secret store.
	client := therundown.NewClient(therundown.WithAPIKey(os.Getenv("MY_RUNDOWN_KEY")))
	fmt.Println(client.HasAPIKey()) // true or false; the key itself is never exposed

	// Send the key as the key query parameter, not as a header.
	client = therundown.NewClient(therundown.WithQueryAuth())
	sports, _, err := client.Sports.List(ctx)
	if err != nil {
		return err
	}
	fmt.Println(len(sports.GetSports()), "sports")
	return nil
}
