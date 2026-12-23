// Package therundown is the official Go SDK for TheRundown sports data API: real-time odds from
// 30+ books, scores, schedules, player props, futures and live WebSocket streams.
//
// # Getting started
//
// Create a client and call a method. The client reads the API key from the THERUNDOWN_API_KEY
// environment variable, unless you pass [WithAPIKey].
//
//	client := therundown.NewClient()
//
//	// Today's NBA games with the main moneyline, spread and total.
//	const offset = 300 // minutes behind UTC: US Eastern standard time
//	today := time.Now().UTC().Add(-offset * time.Minute).Format(time.DateOnly)
//	result, resp, err := client.Events.List(ctx, 4, today, &therundown.EventsListParams{
//		Offset: therundown.Int64(offset),
//		MarketIDs: []int64{1, 2, 3},
//		MainLine:  therundown.Bool(true),
//	})
//	if err != nil {
//		return err
//	}
//	for _, event := range result.GetEvents() {
//		fmt.Println(event.GetEventID(), event.GetEventDate())
//	}
//	used, _ := resp.DataPoints()
//
// Create one [Client] and reuse it. A client is safe for use by many goroutines.
//
// # Calls
//
// The client groups the endpoints by resource: [Client.Sports], [Client.Events],
// [Client.Markets], [Client.Odds], [Client.Futures] and so on. The legacy V1 endpoints are
// under [Client.V1] and the WebSocket streams under [Client.Stream].
//
// Every method takes a [context.Context] first, then the required arguments, then a pointer to
// a Params struct with the optional parameters (nil for none), then options for that one call.
// It returns the typed result, a [Response] and an error. Optional numbers and booleans are
// pointers: fill them in with [Int64] and [Bool].
//
// For an endpoint this version has no method for, use [Client.Do].
//
// # Responses
//
// The API leaves out fields that have no value, and a missing score is not a score of 0. So
// response fields are pointers, and every type has Get methods that are safe to call on nil:
//
//	home := event.GetScore().GetScoreHome() // 0 when the event has no score yet
//
// A [Response] carries the status, the headers, the body as it arrived, and the usage figures
// the API sends in headers, such as [Response.DataPoints] and [Response.RateLimit].
//
// Endpoints that page have an All method, such as [FuturesService.ListAll], that returns an
// iterator for a range loop and fetches pages as you go.
//
// # Errors
//
// An error status from the API is an [*APIError] with the status, the API's message and a
// request id. Test for the kind with [errors.Is] and [ErrAuthentication], [ErrPermissionDenied],
// [ErrNotFound], [ErrRateLimit], [ErrBadRequest] or [ErrServer]. When no response arrived, the
// error is a [*ConnectionError]. The API key never appears in an error.
//
// # Retries and timeouts
//
// A failed call is retried up to 2 times with exponential backoff and jitter: on connection
// errors, timeouts, 408, 5xx and rate-limit 429 responses, honoring Retry-After. Each attempt
// times out after 30 seconds. Change this with [WithMaxRetries], [WithRetry] and [WithTimeout],
// for the client or for one call.
//
// # Streams
//
// [StreamService.Markets] opens a stream of price changes, and [StreamService.Multiplexed] one
// connection that carries several subscriptions. Messages are typed, and a stream reconnects
// and subscribes again by itself after a lost connection.
//
//	stream, err := client.Stream.Markets(ctx, &therundown.MarketsStreamParams{SportIDs: []int64{4}})
//	if err != nil {
//		return err
//	}
//	defer stream.Close()
//	for message, err := range stream.Messages(ctx) {
//		if err != nil {
//			return err
//		}
//		if price, ok := message.(*therundown.MarketPriceMessage); ok {
//			shown := price.Data.GetPrice()
//			if price.Data.GetClosedAt() != "" {
//				shown = "closed" // a closed line keeps its last price
//			}
//			fmt.Println(price.Data.GetEventID(), price.Data.GetLine(), shown)
//		}
//	}
//
// The API documentation is at https://docs.therundown.io.
package therundown
