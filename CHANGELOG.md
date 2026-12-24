# Changelog

All notable changes to this package are recorded in this file. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the package follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## 2.0.0 - 2026-12-24

The number is 2 because some types are gone, so the import path changes too. Methods and parameters of 1.0.0 work as before. If you use a plays subscription on the multiplexed stream, please upgrade: 1.0.0 can ask for a failed replay again and again, without end (see Fixed).

### Upgrade from 1.0.0

- The module path ends in `/v2`, as Go requires from version 2 on. Run `go get github.com/TheRundown/therundown-go/v2`, and add `/v2` to the import path in your files. The package name is still `therundown`.
- Public odds, schedule and tournament events use the shared types. Every field is still there with the same name and type. If your code names one of the old types, use the new one:

  | 1.0.0 | 2.0.0 |
  |---|---|
  | `PublicOddsScore`, `PublicTournamentScore`, `PublicScheduleEventScore`, `PublicScheduleFinalEventScore`, `PublicScheduleUpcomingEventScore` | `Score` |
  | `PublicOddsSchedule`, `PublicTournamentSchedule`, `PublicScheduleEventSchedule`, `PublicScheduleFinalEventSchedule`, `PublicScheduleUpcomingEventSchedule` | `Schedule` |
  | `PublicOddsTeam`, `PublicOddsNormalizedTeam`, `PublicTournamentTeam`, `PublicTournamentNormalizedTeam`, `PublicScheduleNormalizedTeam`, `PublicScheduleEventNormalizedTeam` | `TeamNormalized` |
  | `PublicOddsConference`, `PublicScheduleConference`, `PublicScheduleEventConference` | `Conference` |
  | `PublicOddsDivision`, `PublicScheduleDivision`, `PublicScheduleEventDivision` | `Division` |

- `MarketHistoryMeta` has no `MarketID` and no `GetMarketID`. The API never sent it.
- A `resync_hint` from a stream is a `*ResyncHintFrame` or a `*ResyncHintMessage`, no longer an `*UnknownFrame`. If your code looks for it among the unknown frames, add a case for the new types. Otherwise it misses the hint without an error.

### Added

- `OnResumeFailed` and `ResumeFailure`: the multiplexed stream tells you when it gave up on replaying the plays a plays subscription missed, with the subscription's ID and the positions the replay started from. The function is called once the subscription is live again, so a catch-up from REST can start then.
- `client.Markets.HistoryAll` reads an event's whole price history page by page, and `MarketsHistoryParams` has a `Cursor`.
- `client.Odds.Dislocations`, `client.Odds.DislocationsForEvent` and `client.Odds.DislocationsByDate` for price differences between sportsbooks and exchanges, and `client.Odds.Sample` for the free sample.
- `client.V1.Lines.Moneyline`, `Spread` and `Total` read a line's history page by page: their params have `Limit` and `Cursor`, and the responses have `Meta`. While `Meta.HasMore` is true, send the same request again with `Cursor` set to `Meta.NextCursor`.
- `AvailableMarket` has `BookCount`: with `IncludeCounts`, the number of sportsbooks that price the market, from `client.Markets.Available` and `AvailableByDate`.
- `resync_hint` is now typed: `ResyncHintFrame` on the multiplexed stream and `ResyncHintMessage` on the markets stream. Before, it arrived as `*UnknownFrame`.
- `DeltaMeta` has `HasMore`: while it is true on `client.Events.Delta`, `client.V1.Events.Delta` or `client.V1.Events.DeltaV2`, more changes are waiting. Send the next request right away.
- `StreamMeta` has `TimestampMS`: when the server published the message, in Unix milliseconds. Compare it with your clock to see whether your program keeps up.

### Changed

- The docs of `LastDeltaID` and of `DeltaLastID` on deltas and snapshots no longer suggest resuming `Markets.Delta` from a socket cursor. Keep your own checkpoint, as in [Catch up on every change](https://docs.therundown.io/api-reference/v2/websocket#catch-up-on-every-change).
- The descriptions of `Offset` say which way it counts: minutes behind UTC, so 300 for US Eastern standard time.
- About 450 descriptions of fields and parameters changed. They are the published ones at docs `b64f1aa`. Among them: `line_scope=main` has spreads and totals only for games from September 8, 2026 on, responses that use no data points have no `X-Datapoints` header, a V1 line history page can hold fewer rows than the limit and still have more, and `Moneyline` and `Spread` of a `V1Line` can be `nil` in college basketball games at a neutral site. The texts of `SideADislocationBps` and `SideBDislocationBps` on a consensus exchange were the wrong way round: the fields are the fair probability minus the probability of the exchange's price, so above zero the exchange pays more than the fair price. The text of `client.Markets.Delta` now says to read on while `meta.has_more` is true, even after an empty answer.

### Fixed

- When the server cannot replay the plays a plays subscription missed, it closes the stream with `resume_failed:reconnect_and_retry`. The stream asked for the same replay on every reconnect, without end, and each time it sent the other subscriptions again, whose snapshots cost their data points again. It now gives up when two connections in a row end before the subscription's `resume_complete` with no replayed play, whatever the close reason, because that reason does not always arrive; closes the server plans do not count. It then subscribes again without `ResumePlays`, with the events in `EventIDs`, and calls the function set with `OnResumeFailed`.
- A plays subscription made with `ResumePlays` asked again for the positions you passed after a reconnect until it had a play of every event, so plays came again, and a replay cut short after some of its plays could repeat without end. It now resumes from the later of your position and the last play delivered, event by event.
- The stream samples and the polling sample in the README, in `examples/`, in the doc comments and in `example_test.go` print `closed` for a line with `closed_at`. A closed line keeps its last price, and the samples printed it as if the line were open. If you copied one, check `GetClosedAt()` before you use the price.
- `client.Markets.HistoryAll`, `client.Futures.ListAll` and `client.Promotions.ListAll` read on after an empty page that gives a next cursor. The API can leave a page of an event's price history empty while older rows follow, when your key may see none of that page's rows. The loop ended there and left the older rows out, without an error. It now ends when a page gives no next cursor, or a cursor it already used.

## 1.0.0 - 2026-12-06

First release.

### Added

- `therundown.NewClient` with a typed method for every REST endpoint of the API: V2 (`Sports`, `Events`, `Markets`, `Odds`, `Futures`, `Promotions`, `Teams`, `Players`, `Stats`, `Reference`, `Public`) and legacy V1 (`client.V1`).
- Typed parameters and a typed model for every response, generated from the API's OpenAPI description and checked against live responses. Response fields are pointers with nil-safe `Get` methods.
- `...All` methods that page through cursor endpoints as iterators for a range loop.
- API key from `WithAPIKey` or the `THERUNDOWN_API_KEY` environment variable, sent in the `X-TheRundown-Key` header or, with `WithQueryAuth`, as the `key` query parameter. The key is removed from error messages and URLs.
- Retries with exponential backoff and jitter for connection errors, timeouts, 408, 429 and 5xx responses, honoring `Retry-After`. Configurable for the client and for one call.
- Timeouts for the client and for one call, and a `context.Context` on every call.
- Typed errors: `*APIError` with the status, code, message, request id and response, matched with `errors.Is` against `ErrBadRequest`, `ErrAuthentication`, `ErrPermissionDenied`, `ErrNotFound`, `ErrRateLimit` and `ErrServer`; plus `*ConnectionError`, `*UnexpectedResponseError`, `ErrMissingAPIKey` and `ErrInvalidArgument`.
- Usage and rate-limit headers on every response (`resp.DataPoints`, `resp.DataPointsRemaining`, `resp.RateLimit`, `resp.Tier` and more).
- WebSocket streams: `client.Stream.Markets`, `client.Stream.Multiplexed` and `client.Stream.V1`, with typed messages, heartbeat monitoring, automatic reconnect with backoff, resubscribe after reconnect, play-by-play resume, gap detection and a clean close.
- `client.Do` for API paths the package has no method for yet.
- Go 1.23 and later. One dependency outside the standard library, `github.com/coder/websocket`.
