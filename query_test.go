package therundown

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The contract table sends every parameter once. This covers what is easy to drop or to send by
// mistake.
func TestOptionalParameters(t *testing.T) {
	const day = "2026-12-06"
	east := time.FixedZone("IST", 5*3600+1800)
	for want, call := range map[string]func(c *Client) error{
		"/api/v2/sports/4/events/2026-12-06": func(c *Client) error {
			return errOf(c.Events.List(background, 4, day, &EventsListParams{OddsFormat: "", MarketIDs: []int64{}, EventStatus: []string{}, Include: []EventInclude{}}))
		},
		"/api/v2/sports/4/events/2026-12-06?offset=0&hide_closed=false": func(c *Client) error {
			return errOf(c.Events.List(background, 4, day, &EventsListParams{Offset: Int64(0), HideClosed: Bool(false)}))
		},
		"/api/v2/sports/4/events/2026-12-06?offset=-300&market_ids=9007199254740993%2C-1": func(c *Client) error {
			return errOf(c.Events.List(background, 4, day, &EventsListParams{Offset: Int64(-300), MarketIDs: []int64{9007199254740993, -1}}))
		},
		"/api/v2/sports/4/markets/2026-12-06?include_counts=0": func(c *Client) error {
			return errOf(c.Markets.Available(background, 4, day, &MarketsAvailableParams{IncludeCounts: Bool(false)}))
		},
		"/api/v2/sports/dates?sport_ids=4": func(c *Client) error {
			return errOf(c.Sports.DatesForSports(background, []int64{4}, &SportsDatesForSportsParams{ExcludeCanceled: false}))
		},
		// A time is sent in UTC, with its fraction.
		"/api/v2/events/e1/markets/history?from=2026-12-06T05%3A00%3A00.5Z": func(c *Client) error {
			return errOf(c.Markets.History(background, "e1", &MarketsHistoryParams{From: time.Date(2026, 12, 6, 10, 30, 0, 500000000, east)}))
		},
		// Parameters of the call come last, and a name can be sent twice.
		"/api/v2/sports?x=1&x=": func(c *Client) error {
			return errOf(c.Sports.List(background, WithQuery("x", "1"), WithQuery("x", "")))
		},
		"/api/v2/events/AZaz09-._~%20a+b%2Fc%3Fd=e&f%23g%2541%3Bh%5Ccaf%C3%A9%0A?AZaz09-._~+a%2Bb%2Fc%3Fd%3De%26f%23g%2541%3Bh%5Ccaf%C3%A9%0A=AZaz09-._~+a%2Bb%2Fc%3Fd%3De%26f%23g%2541%3Bh%5Ccaf%C3%A9%0A": func(c *Client) error {
			const text = "AZaz09-._~ a+b/c?d=e&f#g%41;h\\café\n"
			return errOf(c.Events.Get(background, text, nil, WithQuery(text, text)))
		},
	} {
		server := newServer(t, answer(200, "{}"))
		if err := call(server.client()); err != nil {
			t.Error(err)
		} else if got := server.requests()[0].RequestURI; got != want {
			t.Errorf("request = %s\n   want %s", got, want)
		}
	}
}

// Every call of every service works without its optional parameters, gives only an error when it
// fails, and refuses a required argument that is empty.
func TestEveryCall(t *testing.T) {
	var status atomic.Int64
	client := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(status.Load()))
		io.WriteString(w, "null")
	}).client()
	empty := regexp.MustCompile("^therundown: invalid argument: [a-z][A-Za-z]+ must not be empty$")
	calls := 0
	for _, services := range []reflect.Value{reflect.ValueOf(client).Elem(), reflect.ValueOf(client.V1).Elem()} {
		for i := range services.NumField() {
			service := services.Field(i)
			if field := services.Type().Field(i); !field.IsExported() || field.Name == "Stream" || field.Name == "V1" {
				continue
			}
			for j := range service.NumMethod() {
				method := service.Method(j)
				name := fmt.Sprint(service.Type(), ".", service.Type().Method(j).Name)
				calls++

				args := []reflect.Value{reflect.ValueOf(background)}
				var required []int
				for k := 1; k < method.Type().NumIn()-1; k++ {
					arg := reflect.New(method.Type().In(k)).Elem()
					switch arg.Kind() {
					case reflect.Int64:
						arg.SetInt(4)
					case reflect.String:
						arg.SetString("x")
					case reflect.Slice:
						arg.Set(reflect.MakeSlice(arg.Type(), 1, 1))
					case reflect.Pointer:
						if !strings.HasSuffix(arg.Type().String(), "Params") {
							arg.Set(reflect.New(arg.Type().Elem()))
						}
					}
					if arg.Kind() != reflect.Int64 && !arg.IsZero() {
						required = append(required, k)
					}
					args = append(args, arg)
				}
				// call makes the call and gives its error. No result may come with one.
				call := func(args []reflect.Value) error {
					var out, err reflect.Value
					if results := method.Call(args); len(results) == 3 {
						out, err = results[0], results[2]
					} else {
						// A loop over the items of every page.
						for out, err = range results[0].Seq2() {
						}
					}
					if !err.IsValid() || err.IsNil() {
						return nil
					}
					if !out.IsNil() {
						t.Errorf("%s gave a result with its error", name)
					}
					return err.Interface().(error)
				}

				status.Store(200)
				if err := call(args); err != nil {
					t.Errorf("%s: %v", name, err)
				}
				status.Store(404)
				if err := call(args); !errors.Is(err, ErrNotFound) {
					t.Errorf("%s: err = %v, want a 404", name, err)
				}
				for _, k := range required {
					without := slices.Clone(args)
					without[k] = reflect.Zero(args[k].Type())
					if err := call(without); !errors.Is(err, ErrInvalidArgument) || !empty.MatchString(err.Error()) {
						t.Errorf("%s without argument %d: err = %v", name, k, err)
					}
				}
			}
		}
	}
	if calls != 86 {
		t.Errorf("%d calls, want all 86", calls)
	}
}
