// Command smoke checks the package end to end against the live API.
//
//	THERUNDOWN_API_KEY=... go run ./internal/smoke
//
// It reads data, opens one WebSocket connection at a time and closes it as soon as each check
// is done. The stream checks are skipped when the key's plan has no WebSocket access. The key
// is never printed.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	therundown "github.com/TheRundown/therundown-go"
)

const (
	nfl = 2
	nba = 4
)

// A skipped check is one the key's plan does not allow.
type skipped struct{ reason string }

func (s skipped) Error() string { return s.reason }

func require(ok bool, format string, args ...any) error {
	if ok {
		return nil
	}
	return fmt.Errorf(format, args...)
}

func today() string { return time.Now().Format(time.DateOnly) }

// keyless returns a client built while no key variable is set, so it has no key.
func keyless() *therundown.Client {
	names := []string{"THERUNDOWN_API_KEY", "RUNDOWN_KEY"}
	saved := map[string]string{}
	for _, name := range names {
		if value, ok := os.LookupEnv(name); ok {
			saved[name] = value
			os.Unsetenv(name)
		}
	}
	defer func() {
		for name, value := range saved {
			os.Setenv(name, value)
		}
	}()
	return therundown.NewClient()
}

// streamUnavailable turns "the plan has no stream access" into a skip.
func streamUnavailable(err error) error {
	if errors.Is(err, therundown.ErrPermissionDenied) || errors.Is(err, therundown.ErrRateLimit) {
		return skipped{"stream not available for this key: " + err.Error()}
	}
	return err
}

func main() {
	key := os.Getenv("THERUNDOWN_API_KEY")
	if strings.TrimSpace(key) == "" {
		fmt.Println("THERUNDOWN_API_KEY is not set: nothing to check")
		return
	}
	client := therundown.NewClient()

	checks := []struct {
		name string
		run  func(ctx context.Context) error
	}{
		{"lists sports without a key", func(ctx context.Context) error {
			anonymous := keyless()
			if anonymous.HasAPIKey() {
				return errors.New("the keyless client has a key")
			}
			sports, resp, err := anonymous.Sports.List(ctx)
			if err != nil {
				return err
			}
			first := sports.GetSports()
			return require(resp.StatusCode == 200 && len(first) > 0 && first[0].GetSportID() > 0 && first[0].GetSportName() != "",
				"status %d, %d sports", resp.StatusCode, len(first))
		}},
		{"gets events with markets and reports usage headers", func(ctx context.Context) error {
			events, resp, err := client.Events.List(ctx, nba, today(), &therundown.EventsListParams{
				MarketIDs: []int64{1, 2, 3},
				MainLine:  therundown.Bool(true),
			})
			if err != nil {
				return err
			}
			if _, ok := resp.DataPoints(); !ok || resp.Tier() == "" || resp.RequestID() == "" {
				return fmt.Errorf("usage headers missing: tier %q, request id %q", resp.Tier(), resp.RequestID())
			}
			for _, event := range events.GetEvents() {
				if event.GetEventID() == "" || event.GetSportID() != nba {
					return fmt.Errorf("event %q has sport %d", event.GetEventID(), event.GetSportID())
				}
			}
			return nil
		}},
		{"accepts the key as a query parameter", func(ctx context.Context) error {
			dates, resp, err := therundown.NewClient(therundown.WithQueryAuth()).Sports.Dates(ctx, nba, nil)
			if err != nil {
				return err
			}
			return require(resp.StatusCode == 200 && dates != nil, "status %d", resp.StatusCode)
		}},
		{"pages through futures", func(ctx context.Context) error {
			seen := map[string]bool{}
			for competition, err := range client.Futures.ListAll(ctx, nfl, &therundown.FuturesListParams{Limit: therundown.Int64(5)}) {
				if err != nil {
					return err
				}
				id := competition.GetEventID()
				if id == "" || seen[id] {
					return fmt.Errorf("competition %q is empty or repeated", id)
				}
				seen[id] = true
				if len(seen) >= 12 {
					break
				}
			}
			return require(len(seen) > 0, "no futures competitions")
		}},
		{"lists market definitions, sportsbooks and teams", func(ctx context.Context) error {
			markets, _, err := client.Markets.List(ctx, nil)
			if err != nil {
				return err
			}
			affiliates, _, err := client.Reference.Affiliates(ctx, nil)
			if err != nil {
				return err
			}
			teams, _, err := client.Sports.Teams(ctx, nba)
			if err != nil {
				return err
			}
			return require(len(markets) > 0 && len(affiliates.GetAffiliates()) > 0 && len(teams.GetTeams()) > 0,
				"%d markets, %d sportsbooks, %d teams", len(markets), len(affiliates.GetAffiliates()), len(teams.GetTeams()))
		}},
		{"polls price changes with a cursor", func(ctx context.Context) error {
			events, _, err := client.Events.List(ctx, nba, today(), &therundown.EventsListParams{MarketIDs: []int64{1, 2, 3}})
			if err != nil {
				return err
			}
			cursor := events.GetMeta().GetDeltaLastID().String()
			if cursor == "" {
				return errors.New("the events response has no delta_last_id")
			}
			changes, resp, err := client.Markets.Delta(ctx, cursor, nil)
			if err != nil {
				return err
			}
			return require(resp.StatusCode == 200 && changes != nil, "status %d", resp.StatusCode)
		}},
		{"rejects a key that is not valid", func(ctx context.Context) error {
			bad := therundown.NewClient(therundown.WithAPIKey("sdk-integration-test-invalid-key"), therundown.WithMaxRetries(0))
			_, _, err := bad.Events.List(ctx, nba, today(), nil)
			var apiErr *therundown.APIError
			if !errors.Is(err, therundown.ErrAuthentication) || !errors.As(err, &apiErr) || apiErr.StatusCode != 401 {
				return fmt.Errorf("got %v, want a 401", err)
			}
			return nil
		}},
		{"reports an unknown event as an APIError with a request id", func(ctx context.Context) error {
			_, _, err := client.Events.Get(ctx, "sdk-integration-test-no-such-event", nil)
			var apiErr *therundown.APIError
			if !errors.As(err, &apiErr) {
				return fmt.Errorf("got %v, want an *APIError", err)
			}
			return require((apiErr.StatusCode == 400 || apiErr.StatusCode == 404) && apiErr.Message != "" && apiErr.RequestID != "",
				"status %d, message %q, request id %q", apiErr.StatusCode, apiErr.Message, apiErr.RequestID)
		}},
		{"opens the markets stream and closes it cleanly", func(ctx context.Context) error {
			stream, err := client.Stream.Markets(ctx, nil, therundown.WithUsageInterval(15*time.Second), therundown.WithoutReconnect())
			if err != nil {
				return streamUnavailable(err)
			}
			defer stream.Close()
			if stream.State() != therundown.StreamOpen {
				return fmt.Errorf("state %q, want open", stream.State())
			}
			// Prices move all day, and a usage message arrives within 15 seconds in any case.
			message, err := stream.Next(ctx)
			if err != nil {
				return err
			}
			switch message.(type) {
			case *therundown.MarketPriceMessage, *therundown.UsageMessage:
			default:
				return fmt.Errorf("first message is a %T (%s)", message, message.MessageType())
			}
			stream.Close()
			if _, err := stream.Next(ctx); !errors.Is(err, therundown.ErrStreamClosed) || stream.State() != therundown.StreamClosed {
				return fmt.Errorf("after Close: Next returned %v, state %q", err, stream.State())
			}
			return nil
		}},
		{"subscribes on the multiplexed stream and receives a snapshot", func(ctx context.Context) error {
			stream, err := client.Stream.Multiplexed(ctx, therundown.WithoutReconnect())
			if err != nil {
				return streamUnavailable(err)
			}
			defer stream.Close()
			subscription, err := stream.Subscribe(ctx, therundown.ChannelScores, &therundown.SubscriptionParams{
				SportIDs: []int64{nba},
				Date:     today(),
				Snapshot: true,
			})
			if err != nil {
				return streamUnavailable(err)
			}
			if subscription.Channel != therundown.ChannelScores || subscription.ID == "" {
				return fmt.Errorf("subscription = %+v", subscription)
			}
			var subscribed, snapshot bool
			for count := 0; count < 500; count++ {
				message, err := stream.Next(ctx)
				if err != nil {
					return err
				}
				switch m := message.(type) {
				case *therundown.SubscribedFrame:
					subscribed = true
				case *therundown.EventsSnapshotFrame:
					snapshot = true
				case *therundown.SnapshotCompleteFrame:
					// A usage message can come first. The snapshot follows the subscription.
					return require(subscribed && snapshot, "subscribed %v, snapshot %v", subscribed, snapshot)
				case *therundown.SnapshotErrorFrame:
					return fmt.Errorf("snapshot error %s: %s", m.Code, m.Message)
				case *therundown.UnknownFrame:
					return fmt.Errorf("unknown frame of type %q", m.Type)
				}
			}
			return errors.New("the snapshot did not end")
		}},
		{"opens the legacy V1 stream", func(ctx context.Context) error {
			stream, err := client.Stream.V1(ctx, nil, therundown.WithUsageInterval(15*time.Second), therundown.WithoutReconnect())
			if err != nil {
				return streamUnavailable(err)
			}
			defer stream.Close()
			message, err := stream.Next(ctx)
			if err != nil {
				return err
			}
			if unknown, ok := message.(*therundown.UnknownFrame); ok {
				return fmt.Errorf("unknown frame of type %q", unknown.Type)
			}
			return nil
		}},
	}

	failed := 0
	passed := 0
	for _, check := range checks {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		started := time.Now()
		err := check.run(ctx)
		cancel()
		took := time.Since(started).Round(time.Millisecond)
		var skip skipped
		switch {
		case err == nil:
			passed++
			fmt.Printf("PASS  %s (%s)\n", check.name, took)
		case errors.As(err, &skip):
			fmt.Printf("SKIP  %s: %s\n", check.name, strings.ReplaceAll(skip.reason, key, "[redacted]"))
		default:
			failed++
			fmt.Printf("FAIL  %s: %s\n", check.name, strings.ReplaceAll(err.Error(), key, "[redacted]"))
		}
		if strings.Contains(check.name, "stream") {
			// The plan allows one connection at a time. Give the server a moment to free it.
			time.Sleep(1500 * time.Millisecond)
		}
	}
	fmt.Printf("%d of %d checks passed\n", passed, len(checks))
	if failed > 0 {
		os.Exit(1)
	}
}
