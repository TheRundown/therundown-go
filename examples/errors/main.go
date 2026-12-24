// Command errors shows how to tell the errors of a call apart.
package main

import (
	"context"
	"errors"
	"fmt"

	therundown "github.com/TheRundown/therundown-go/v2"
)

func main() {
	client := therundown.NewClient()
	ctx := context.Background()

	_, _, err := client.Events.Get(ctx, "not-a-real-event-id", nil)

	var apiErr *therundown.APIError
	var connErr *therundown.ConnectionError
	switch {
	case err == nil:
		fmt.Println("no error")
	case errors.Is(err, therundown.ErrAuthentication):
		fmt.Println("Check the API key")
	case errors.Is(err, therundown.ErrRateLimit) && errors.As(err, &apiErr):
		fmt.Printf("Limit reached (%s); retry after %s\n", apiErr.LimitType, apiErr.RetryAfter)
	case errors.As(err, &apiErr):
		// An unknown event id answers 400 with a message that says so.
		fmt.Println(apiErr.StatusCode, apiErr.Message, apiErr.RequestID)
	case errors.As(err, &connErr):
		fmt.Println("No response arrived; timed out:", connErr.Timeout)
	default:
		fmt.Println(err)
	}
}
