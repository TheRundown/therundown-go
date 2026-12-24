// Command request calls an API path directly, with the same authentication, retries and errors
// as the typed methods.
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

	var out struct {
		Sports []struct {
			SportID   int64  `json:"sport_id"`
			SportName string `json:"sport_name"`
		} `json:"sports"`
	}
	resp, err := client.Do(ctx, "GET", "/api/v2/sports", nil, &out)
	if err != nil {
		return err
	}
	fmt.Println(len(out.Sports), "sports,", len(resp.Body), "bytes")
	return nil
}
