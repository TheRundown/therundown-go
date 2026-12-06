package therundown

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"testing"
)

// TestOneClientFromManyGoroutines shares one client between 20 goroutines. Some goroutines add
// per-call options; every answer must match its own request, and no option may leak into
// another call. Run it with -race.
func TestOneClientFromManyGoroutines(t *testing.T) {
	const goroutines = 20
	const callsEach = 15
	srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
		// The answer carries back what the request sent, so a mix-up between calls shows.
		q := r.URL.Query()
		id := int64(-1)
		if n := q.Get("n"); n != "" {
			id, _ = strconv.ParseInt(n, 10, 64)
		}
		if h := r.Header.Get("X-N"); h != q.Get("n") {
			w.WriteHeader(400)
			fmt.Fprintf(w, `{"message":"header %q does not match query %q"}`, h, q.Get("n"))
			return
		}
		describe := fmt.Sprintf("hdrkey=%s|querykey=%s|shared=%s|client=%s",
			r.Header.Get("X-TheRundown-Key"), q.Get("key"), r.Header.Get("X-Client"), q.Get("client"))
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"sports":[{"sport_id":%d,"sport_name":%q}]}`, id, describe)
	})
	c, _ := newTestClient(t, srv.URL, WithHeader("X-Client", "shared"), WithQuery("client", "1"))

	var wg sync.WaitGroup
	errs := make(chan error, goroutines*callsEach*2)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < callsEach; i++ {
				n := int64(g*1000 + i)
				num := strconv.FormatInt(n, 10)
				var opts []Option
				wantID, wantHeaderKey, wantQueryKey := int64(-1), testKey, ""
				switch g % 4 {
				case 1:
					opts = []Option{WithQuery("n", num), WithHeader("X-N", num)}
					wantID = n
				case 2:
					wantHeaderKey = fmt.Sprintf("key-%d", g)
					opts = []Option{WithAPIKey(wantHeaderKey), WithQuery("n", num), WithHeader("X-N", num), WithMaxRetries(0)}
					wantID = n
				case 3:
					opts = []Option{WithQueryAuth(), WithQuery("n", num), WithHeader("X-N", num), WithRetry(RetryConfig{InitialDelay: 1})}
					wantID, wantHeaderKey, wantQueryKey = n, "", testKey
				}
				out, resp, err := c.Sports.List(context.Background(), opts...)
				if err != nil {
					errs <- fmt.Errorf("goroutine %d call %d: %w", g, i, err)
					continue
				}
				if resp.StatusCode != 200 || resp.Retries != 0 {
					errs <- fmt.Errorf("goroutine %d call %d: status %d, retries %d", g, i, resp.StatusCode, resp.Retries)
				}
				got := out.GetSports()
				want := fmt.Sprintf("hdrkey=%s|querykey=%s|shared=shared|client=1", wantHeaderKey, wantQueryKey)
				if len(got) != 1 || got[0].GetSportID() != wantID || got[0].GetSportName() != want {
					errs <- fmt.Errorf("goroutine %d call %d: got %+v, want id %d and %q", g, i, got, wantID, want)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// TestSharedClientRetriesUnderLoad checks that 20 calls that each need one retry, made at once
// through one client, each get their own answer and their own retry count.
func TestSharedClientRetriesUnderLoad(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	srv := serverWithHandler(t, func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		mu.Lock()
		seen[id]++
		attempt := seen[id]
		mu.Unlock()
		if attempt == 1 {
			w.WriteHeader(503)
			return
		}
		fmt.Fprintf(w, `{"sports":[{"sport_id":%s}]}`, id)
	})
	c, sl := newTestClient(t, srv.URL)
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			out, resp, err := c.Sports.List(context.Background(), WithQuery("id", strconv.Itoa(g)))
			if err != nil {
				errs <- err
				return
			}
			if resp.Retries != 1 || out.GetSports()[0].GetSportID() != int64(g) {
				errs <- fmt.Errorf("goroutine %d: retries %d, sport %d", g, resp.Retries, out.GetSports()[0].GetSportID())
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if len(sl.waits()) != 20 {
		t.Errorf("waits = %d, want 20", len(sl.waits()))
	}
}
