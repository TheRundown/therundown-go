# TheRundown Go SDK

[![Go Reference](https://pkg.go.dev/badge/github.com/TheRundown/therundown-go/v2.svg)](https://pkg.go.dev/github.com/TheRundown/therundown-go/v2)
[![CI](https://github.com/TheRundown/therundown-go/actions/workflows/ci.yml/badge.svg)](https://github.com/TheRundown/therundown-go/actions/workflows/ci.yml)
[![Go 1.23+](https://img.shields.io/badge/go-1.23%2B-00ADD8.svg)](https://go.dev/dl/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

The official Go SDK for [TheRundown](https://therundown.io) sports data API: real-time odds from 30+ books, scores, schedules, player props, futures and live WebSocket streams.

- Every REST endpoint of the API, V2 and legacy V1, with typed parameters and typed responses
- Plain Go: a `context.Context` first, functional options, errors that work with `errors.Is` and `errors.As`, range loops over paged lists
- Live WebSocket streams with typed messages, automatic reconnect and resubscribe
- Retries with exponential backoff and jitter, timeouts, and typed errors
- Usage and rate-limit headers on every response
- One dependency outside the standard library, for WebSockets. Go 1.23 and later

Full API documentation: [docs.therundown.io](https://docs.therundown.io)

## Install

```sh
go get github.com/TheRundown/therundown-go/v2
```

The package name is `therundown`. Import it as `therundown "github.com/TheRundown/therundown-go/v2"`.

## Quickstart

1. Get an API key at [therundown.io/api](https://therundown.io/api).
2. Put it in the `THERUNDOWN_API_KEY` environment variable.
3. Make your first call:

```go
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
```

`Offset` is in minutes behind UTC. With 300 the day starts at 05:00 UTC, which is midnight Eastern standard time. Without it the day starts at midnight UTC, and an evening game in the United States is usually on the next date. Take the date with the same minutes subtracted, as above.

Sport IDs, sportsbook (affiliate) IDs and market IDs are listed in the [reference tables](https://docs.therundown.io/reference/sports), and the SDK can fetch them too: `client.Sports.List`, `client.Reference.Affiliates` and `client.Markets.List`.

Every snippet below is taken from a complete program in [`examples/`](examples), which you can run with `go run ./examples/quickstart` and so on.

## Calls

The client groups the endpoints by resource: `client.Sports`, `client.Events`, `client.Markets`, `client.Odds`, `client.Futures`, `client.Promotions`, `client.Teams`, `client.Players`, `client.Stats`, `client.Reference` and `client.Public`. The legacy V1 endpoints are under `client.V1`, and the WebSocket streams under `client.Stream`.

Every method has the same shape:

- A `context.Context` comes first. Cancel it or give it a deadline to stop the call.
- The required arguments follow.
- Optional parameters go in a `...Params` struct. Pass `nil` when you need none. Optional numbers and booleans are pointers, so the helpers `therundown.Int64` and `therundown.Bool` are there to fill them in.
- Options for that one call come last, for example `therundown.WithTimeout(5*time.Second)`.

A method returns the typed result, a `*therundown.Response` and an error. Create one client and reuse it. A client is safe for use by many goroutines.

## Authentication

The client reads the key from `therundown.WithAPIKey` or, when that is left out, from the `THERUNDOWN_API_KEY` environment variable.

```go
	// Pass the key yourself, for example from your own secret store.
	client := therundown.NewClient(therundown.WithAPIKey(os.Getenv("MY_RUNDOWN_KEY")))
	fmt.Println(client.HasAPIKey()) // true or false; the key itself is never exposed
```

By default the key travels in the `X-TheRundown-Key` request header. The API also accepts it as a `key` query parameter, which you can select with `therundown.WithQueryAuth`:

```go
	// Send the key as the key query parameter, not as a header.
	client = therundown.NewClient(therundown.WithQueryAuth())
	sports, _, err := client.Sports.List(ctx)
	if err != nil {
		return err
	}
	fmt.Println(len(sports.GetSports()), "sports")
```

Keep the key on your server. Do not ship it in client-side code, and do not commit it. The SDK never logs the key and removes it from error messages and URLs. A few endpoints, such as `client.Sports.List` and the `client.Public` resource, need no key at all.

## Responses

Every call returns the typed result and a `*therundown.Response`. The response describes the HTTP exchange, including the usage figures the API sends in headers:

```go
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
```

Response fields are pointers, because the API leaves out fields that have no value, and a missing score is not a score of 0. Every type has `Get` methods that are safe to call on nil, so a chain never panics:

```go
	// Fields are pointers, and the Get methods are safe on nil.
	for _, event := range result.GetEvents() {
		score := event.GetScore()
		fmt.Println(event.GetEventID(), score.GetEventStatus(), score.GetScoreAway(), score.GetScoreHome())
		if score != nil && score.ScoreHome == nil {
			fmt.Println("  no home score yet")
		}
	}
```

A field this version of the SDK does not know yet is not an error. It stays in `resp.Body`, so an API addition never breaks your code. Prices are a `therundown.NumberOrString`, because the `OddsFormat` parameter decides whether the API sends a number or a string. Its `String` and `Float64` methods give you either form.

## +EV (positive expected value)

Compare a prematch price with fair odds estimated from independent sportsbooks. These calls require an Ultra plan or higher.

- Use `client.Odds.Dislocations` for an event ID in the query.
- Use `client.Odds.DislocationsForEvent` for an event ID in the path.
- Use `client.Odds.DislocationsByDate` to scan a sport on one date.

The API returns the estimated percentage return in `ev_pct` and the difference between fair and implied probability in `dislocation_bps` (basis points). The method names and the `dislocations` response field stay the same.

## Pagination

Endpoints that page have an `...All` method that returns an iterator and fetches pages as you go:

```go
	// Every NFL futures competition, fetched 25 at a time.
	params := &therundown.FuturesListParams{Limit: therundown.Int64(25)}
	for competition, err := range client.Futures.ListAll(ctx, 2, params) {
		if err != nil {
			return err
		}
		fmt.Println(competition.GetEventID(), competition.GetEventDate(), len(competition.GetMarkets()), "markets")
	}
```

Price history (`client.Markets.HistoryAll`), promotions and the V1 schedule work the same way. The plain method (`client.Futures.List`) returns one page and its cursor if you would sooner page by hand.

## Polling for changes

Load prices once, then ask only for what changed since. The first call hands you a cursor and each later call hands you the next one:

```go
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
```

A row with `closed_at` reports a line that closed. It still carries the last price.

For the next call pass the `DeltaLastID` and the `AffiliateVisibilityToken` from `changes.GetMeta()`. While `HasMore` is true, more rows are waiting. If `ResetRequired` is true, load a fresh snapshot and start from its cursor. Start polling from a snapshot only when the snapshot's `resp.DataDelaySeconds()` is 0. To have changes pushed to you instead, use the [WebSocket streams](#websocket-streams).

## Errors

An error status from the API is a `*therundown.APIError` that carries the status, the API's message and code, the response and a request id. Test for the kind of failure with `errors.Is`:

| Error | When |
| --- | --- |
| `ErrBadRequest` | 400: a parameter is invalid |
| `ErrAuthentication` | 401: the key is missing or not valid |
| `ErrPermissionDenied` | 403: the plan does not include the request |
| `ErrNotFound` | 404: no such resource |
| `ErrRateLimit` | 429: a rate limit or data point limit was reached |
| `ErrServer` | 500 and above |
| `*ConnectionError` | no response arrived (network, DNS, TLS); `Timeout` says whether the attempt timed out |
| `*UnexpectedResponseError` | the response is not what the API documents, for example not JSON |
| `ErrMissingAPIKey` | the call needs a key and the client has none |
| `ErrInvalidArgument` | an argument or option failed validation before any request |

```go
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
```

A 403 also tells you what would unlock the request: `apiErr.Feature`, `apiErr.RequiredTier` and `apiErr.UpgradeURL`. When your context is cancelled or its deadline passes, the call returns the context's own error.

## Retries and timeouts

The client retries a failed call up to 2 times, with exponential backoff and jitter. It retries connection errors, timeouts, 408, 500, 502, 503, 504 and rate-limit 429 responses, and it honors `Retry-After`. It does not retry other 4xx responses or a 429 that reports a daily or monthly data point limit.

Each attempt times out after 30 seconds. Both settings can be changed for the client or for one call:

```go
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
```

To share connection settings such as proxies or a custom transport, pass your own `*http.Client` with `therundown.WithHTTPClient`.

## WebSocket streams

Streams deliver price changes in real time, with sub-second odds updates. WebSocket access needs an Ultra plan or higher; see [plans](https://therundown.io/pricing/api).

Open a stream, read it with a range loop and close it when you are done. The SDK keeps it connected: it watches for heartbeats, reconnects with backoff after a dropped connection and subscribes again.

### Markets stream

One message per price change, filtered by sport, event, market and sportsbook:

```go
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
```

A closed line keeps its last price, so check `GetClosedAt()` first.

When the server may have missed some price updates, this stream delivers a `*therundown.ResyncHintMessage` and stays open. Load the current prices over REST. To get every change you missed, read `client.Markets.Delta` from your checkpoint (see [Catch up on every change](#catch-up-on-every-change)). This stream carries no cursor, so start your checkpoint from a REST events snapshot.

### Multiplexed stream

One connection that carries several subscriptions: `markets`, `scores`, `plays`, `stats`, `live` and `futures`. Ask for a snapshot to receive the current state first, then live updates. Each kind of message is its own Go type, so a type switch tells them apart:

```go
	stream, err := client.Stream.Multiplexed(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()

	const offset = 300 // minutes behind UTC: US Eastern standard time
	today := time.Now().UTC().Add(-offset * time.Minute).Format(time.DateOnly)
	_, err = stream.Subscribe(ctx, therundown.ChannelScores, &therundown.SubscriptionParams{
		SportIDs: []int64{4},
		Date:     today,
		Offset:   therundown.Int64(offset),
		Snapshot: true,
	})
	if err != nil {
		return err
	}
	_, err = stream.Subscribe(ctx, therundown.ChannelMarkets, &therundown.SubscriptionParams{
		SportIDs:  []int64{4},
		MarketIDs: []int64{1, 2, 3},
		MainLine:  true,
	})
	if err != nil {
		return err
	}

	updates := 0
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			return err
		}
		switch m := message.(type) {
		case *therundown.EventsSnapshotFrame:
			fmt.Println("snapshot:", len(m.Data.GetEvents()), "events")
		case *therundown.ScoreDelta:
			fmt.Println("score:", m.Data.GetEventID(), m.Data.GetScoreAway(), m.Data.GetScoreHome(), m.Data.GetDisplayClock())
		case *therundown.MarketPriceDelta:
			shown := m.Data.GetPrice()
			if m.Data.GetClosedAt() != "" {
				shown = "closed" // a closed line keeps its last price
			}
			fmt.Println("price:", m.Data.GetEventID(), m.Data.GetMarketID(), m.Data.GetLine(), shown)
			updates++
			if updates == 10 {
				return nil
			}
		}
	}
```

`Subscribe` returns when the server accepts the subscription and returns a `*therundown.StreamActionError` when it refuses, for example because the plan allows no more subscriptions. The returned `*therundown.Subscription` can `Unsubscribe`, ask for a fresh `Snapshot` or `Resync` after a gap.

Good to know:

- **Contexts.** The context you pass to `client.Stream.Markets` or `client.Stream.Multiplexed` bounds the wait for the first connection and nothing after it. The stream lives until you call `Close`. The context you pass to `Next` or `Messages` bounds that read.
- **Reconnects.** After a reconnect the stream sends every subscription again. A `plays` subscription resumes from the last play it delivered for each of its events (`EventIDs`, or the events of the `ResumePlays` you passed). The server sends the plays above that position in their current form; corrections made while you were away are not sent. When the server cannot replay them, it closes the stream with `resume_failed:reconnect_and_retry`, but that reason does not always reach the client. So when two connections in a row end before the subscription's `resume_complete` with no replayed play, except closes the server plans (`server_draining`, `server_shutdown`, `…:reconnect_normally`), the stream subscribes it again without `ResumePlays`, with its events in `EventIDs`. Once that subscription's `subscribed` arrives, it calls the function set with `OnResumeFailed` with its `ID` and `Cursors`: read the plays you missed then, as [When a plays resume fails](https://docs.therundown.io/api-reference/v2/websocket#when-a-plays-resume-fails) describes. A resume needs a position for each event of the subscription, 256 events at most: the later of the one you passed in `ResumePlays` and the last play delivered. Until the stream has one for each (before every event has had a play, after a give-up until each event has a new play, and always for a subscription by `SportIDs` only), a reconnect subscribes without `ResumePlays`. The plays missed during that disconnect are then not sent, and nothing reports it: read them from REST after such a reconnect. For prices, read `client.Markets.Delta` from your checkpoint (see [Catch up on every change](#catch-up-on-every-change)).
- **Missed updates.** When the server may have missed some price updates, a `markets` or `futures` subscription gets a `*therundown.ResyncHintFrame` with its `ID`, and the connection stays open. Call `stream.Resync(id, nil)` for its current prices; if the server refuses with `resync_cooldown`, load them over REST. Either way you get the current prices, not the changes in between. To get those, read `client.Markets.Delta` from your checkpoint. `therundown.OnStreamGap` reports a skipped `sub_sequence`, which is a different signal.
- **When a stream ends.** `Next` and the `Messages` loop return an error when the stream cannot go on: `ErrAuthentication` or `ErrPermissionDenied` for a refused key or plan, `ErrRateLimit` when the plan's connection limit is reached, and a `*therundown.StreamClosedError` when the server says not to reconnect. A lost connection is not an error. The stream reconnects and the loop keeps waiting.
- **Slow consumers.** Messages wait in a buffer while your loop is busy. If more than 65,536 pile up (`therundown.WithStreamBuffer` changes the number), the stream ends with `ErrStreamBufferOverflow`. Until then, your prices are late without an error. To check, compare `Meta.TimestampMS`, the time the server published an update in Unix milliseconds, with `time.Now().UnixMilli()`. See [Check That You Keep Up](https://docs.therundown.io/guides/websocket-streaming#check-that-you-keep-up).
- **Usage.** Pass `therundown.WithUsageInterval(60*time.Second)` to receive a usage message with your data point totals every 60 seconds.
- **Closing.** `Close` ends the connection cleanly. It is safe to call more than once and from any goroutine, and a `Messages` loop that is waiting ends quietly. Leaving the loop early does not close the stream, so keep the `defer stream.Close()`.
- **Legacy V1.** `client.Stream.V1` opens the V1 stream for existing integrations.

#### Catch up on every change

A `resync_hint` carries no cursor. The `delta_last_id` on deltas, `resume_complete` and `server_draining` messages, and so `stream.LastDeltaID()`, is only a recent position in the feed, and it can be past changes you never received. So keep your own checkpoint, a cursor up to which you have applied every change:

- **To start:** the `meta.delta_last_id` of an events snapshot that reports `X-Data-Delay-Seconds: 0`, or on the multiplexed stream the `delta_last_id` of a `snapshot_complete` once you have applied the whole snapshot.
- **After that:** the `meta.delta_last_id` of the last `client.Markets.Delta` page you have fully applied. Read on while `meta.has_more` is true, and save each page's changes and its cursor together (see [Polling for changes](#polling-for-changes)).

After a reconnect or a `resync_hint`, read `client.Markets.Delta` from your checkpoint. Send the [visibility token](https://docs.therundown.io/guides/efficient-polling#send-the-visibility-token) of the snapshot you started from: on the multiplexed stream it is the `affiliate_visibility_token` in the snapshot's `data.meta`. The streams add in-play IDs to the `MarketIDs` you subscribe with (for example `41,42,43` to `1,2,3`) unless `IncludeLive` is false, but `client.Markets.Delta` filters market IDs literally. So list the [in-play IDs](https://docs.therundown.io/reference/markets) too, or the read leaves out in-play changes. It also takes at most one `SportID` and one `EventID`. A page's cursor moves past rows that its filters leave out, so keep one checkpoint for each set of filters. Market-delta reads need a plan with zero data delay.

Live updates never move your checkpoint: only a delta page or a whole snapshot that you have applied does. Move it forward with regular delta reads, or the next catch-up has to read through every change since. Not every missed update gets its own hint, so if you need every change, also read from your checkpoint at a steady interval that fits your rate limit, not only when a hint arrives.

If a `resync_hint` arrives while you are already reading from your checkpoint, do not drop it: read on until `meta.has_more` is `false`, then read once more from the cursor of the last page you applied. Do this even if your prices already match, because matching prices do not show that you have every change. If a read fails, the catch-up is still due, so try again later from the same checkpoint.

If you need only the current prices, a fresh snapshot is enough: `Resync` or `Snapshot` on the multiplexed stream, or a REST snapshot. It does not include the changes in between. See [Catch up on every change](https://docs.therundown.io/api-reference/v2/websocket#catch-up-on-every-change) in the API docs.

The [WebSocket guide](https://docs.therundown.io/guides/websocket-streaming) and the [WebSocket reference](https://docs.therundown.io/api-reference/v2/websocket) describe the protocol, channels and per-plan limits.

## More examples

Best available moneyline price on the home team of an upcoming game, across sportsbooks:

```go
	schedule, _, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
		Offset:      therundown.Int64(offset),
		MarketIDs:   []int64{1},
		MainLine:    therundown.Bool(true),
		EventStatus: []string{"STATUS_SCHEDULED"},
	})
	if err != nil {
		return err
	}
	if len(schedule.GetEvents()) == 0 {
		fmt.Println("no upcoming games today")
		return nil
	}

	event := schedule.GetEvents()[0]
	var home *therundown.TeamNormalized
	for _, team := range event.GetTeams() {
		if team.GetIsHome() {
			home = team
		}
	}

	// Without ParticipantID both teams are ranked together.
	best, _, err := client.Odds.BestLineForEvent(ctx, event.GetEventID(), 1, &therundown.OddsBestLineForEventParams{
		ParticipantID: therundown.Int64(home.GetTeamID()),
	})
	if err != nil {
		return err
	}
	fmt.Println("best on", home.GetName(), best.GetBest().GetPrice(), "at", best.GetBest().GetAffiliateName())
	for _, price := range best.GetAll() {
		fmt.Println(price.GetAffiliateName(), price.GetPrice(), price.GetUpdatedAt())
	}
```

Price history for an event:

```go
	history, _, err := client.Markets.History(ctx, schedule.GetEvents()[0].GetEventID(), &therundown.MarketsHistoryParams{
		MarketIDs:    []int64{1},
		AffiliateIDs: []int64{19},
		Limit:        therundown.Int64(20),
	})
	if err != nil {
		return err
	}
	for _, change := range history.GetHistory() {
		fmt.Println(change.GetUpdatedAt(), change.GetLine(), change.GetPrice())
	}
```

Anything the SDK has no method for yet can go through `client.Do`, which applies the same auth, retries and errors:

```go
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
```

## Requirements

- Go 1.23 or later. The SDK is tested on Go 1.23 and on the current release.
- One dependency outside the standard library: [`github.com/coder/websocket`](https://github.com/coder/websocket), which itself has none.

## Links

- [API documentation](https://docs.therundown.io)
- [Quickstart](https://docs.therundown.io/quickstart)
- [API reference](https://docs.therundown.io/api-reference)
- [Package reference on pkg.go.dev](https://pkg.go.dev/github.com/TheRundown/therundown-go/v2)
- [Plans and pricing](https://therundown.io/pricing/api)
- [API status](https://therundown.instatus.com)
- [Changelog](CHANGELOG.md) and [contributing guide](CONTRIBUTING.md)

Questions about the API or your account: support@therundown.io. Bugs in this SDK: [open an issue](https://github.com/TheRundown/therundown-go/issues).

## License

[MIT](LICENSE)
