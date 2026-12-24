# Contributing

Thanks for helping improve the TheRundown Go SDK.

## Where to report what

- A bug in this SDK, or a missing or wrong type: [open an issue](https://github.com/TheRundown/therundown-go/issues) with the SDK version, your Go version and a short program that shows the problem.
- A question about the API, your plan or your account: support@therundown.io.
- A security problem: email support@therundown.io. Please do not open a public issue for it.

Never put an API key in an issue, a pull request, a test or a log. If a key was exposed, rotate it in your [dashboard](https://therundown.io/api).

## Setup

You need Go 1.23 or later. To change generated code you also need Python 3.9 or later with PyYAML.

```sh
git clone https://github.com/TheRundown/therundown-go.git
cd therundown-go
go test ./...
```

## Everyday commands

```sh
go test -race ./...        # unit tests (no network)
go vet ./...               # static checks
gofmt -l .                 # prints the files that need formatting
```

The unit tests use fixtures and local HTTP and WebSocket servers. They never call the API and need no key.

### Live checks

The live tests and the examples call the live API. They read data and use a small number of data points. The stream test needs a plan with WebSocket access and opens one connection at a time.

```sh
THERUNDOWN_API_KEY=... go test -tags live -run TestLive -count=1 .
THERUNDOWN_API_KEY=... go run ./examples/quickstart
```

## Project layout

| Path | What it holds |
| --- | --- |
| `client.go`, `transport.go`, `errors.go`, `response.go`, `pagination.go`, `query.go`, `values.go` | The client: options, requests, retries, errors. Written by hand. |
| `stream.go`, `stream_messages.go`, `stream_multiplexed.go` | The WebSocket streams. Written by hand. |
| `models.go`, `stream_models.go`, `accessors.go`, `enums.go`, `params.go`, `client_gen.go`, one file per resource such as `events.go` | Generated from the OpenAPI description. Do not edit by hand. Each starts with a "Code generated" line. |
| `contract_test.go`, `testdata/` | Generated test data: one sample call per operation, response fixtures and captured stream frames. |
| `examples/` | Complete programs. Every Go block in the README is taken from one of them, and a test checks that. |
| `live_test.go` | The live tests. A normal test run leaves them out. |
| `codegen/` | The generator: the pinned OpenAPI description (`codegen/spec/openapi.yaml`), naming rules and the Go emitter. See `codegen/README.md`. |

## Changing generated code

Models, parameter types and resource methods come from `codegen/spec/openapi.yaml`. To change them, change the generator or its inputs in `codegen/`, then run:

```sh
scripts/generate.sh
go test ./...
```

When the API returns a field the OpenAPI description lacks, add it to `codegen/patches.yaml` with a note on how it was confirmed. The generator fails when a patch is no longer needed, so patches do not go stale.

## Pull requests

- Keep each pull request to one change, with tests that fail without it.
- Run `go test -race ./...`, `go vet ./...` and `gofmt -l .` before you push.
- Add a line to `CHANGELOG.md` under an `Unreleased` heading for anything a user would notice.
- Response fields stay pointers and unknown fields stay allowed, so an API addition never breaks an existing integration.
- The module supports Go 1.23, so keep new language and library features within what Go 1.23 has.
- Keep the dependencies as they are: the standard library and one WebSocket library.
- When you change a README example, change the program in `examples/` that it comes from.

## Releases

Maintainers release by updating `Version` in `version.go` and `CHANGELOG.md`, then tagging `vX.Y.Z` on `main`. Go needs no registry: the module proxy and [pkg.go.dev](https://pkg.go.dev/github.com/TheRundown/therundown-go/v2) pick the tag up. A published tag is never moved or deleted. A new major version also changes the module path in `go.mod` and in every import.
