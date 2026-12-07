package therundown

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
)

const testKey = "test-key-123"

// A contractCase is one sample call and the request it must produce.
type contractCase struct {
	id, name   string
	method     string
	path       string
	query      [][2]string
	keyless    bool
	hasFixture bool
	empty      string
	body       string
	call       func(ctx context.Context, c *Client) (any, *Response, error)
}

func mustDecode(text string, into any) {
	if err := json.Unmarshal([]byte(text), into); err != nil {
		panic(err)
	}
}

// seenRequest is what the test server saw of one request.
type seenRequest struct {
	method string
	path   string
	query  [][2]string
	header http.Header
	body   []byte
}

func rawQueryPairs(t *testing.T, r *http.Request) [][2]string {
	t.Helper()
	var pairs [][2]string
	if r.URL.RawQuery == "" {
		return pairs
	}
	for _, part := range splitQuery(r.URL.RawQuery) {
		pairs = append(pairs, part)
	}
	return pairs
}

func TestContract(t *testing.T) {
	if len(contractCases) != 82 {
		t.Fatalf("got %d contract cases, want 82", len(contractCases))
	}
	for _, tc := range contractCases {
		t.Run(tc.id, func(t *testing.T) {
			payload := []byte(tc.empty)
			if tc.hasFixture {
				var err error
				payload, err = os.ReadFile(filepath.Join("testdata", "fixtures", tc.id+".json"))
				if err != nil {
					t.Fatal(err)
				}
			}
			var seen []seenRequest
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				seen = append(seen, seenRequest{r.Method, r.URL.EscapedPath(), rawQueryPairs(t, r), r.Header.Clone(), body})
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Tier", "ultra")
				w.Write(payload)
			}))
			defer srv.Close()
			client := NewClient(WithAPIKey(testKey), WithBaseURL(srv.URL), WithMaxRetries(0))

			out, resp, err := tc.call(context.Background(), client)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if len(seen) != 1 {
				t.Fatalf("server saw %d requests, want 1", len(seen))
			}
			got := seen[0]
			if got.method != tc.method || got.path != tc.path {
				t.Errorf("request = %s %s, want %s %s", got.method, got.path, tc.method, tc.path)
			}
			if len(got.query) != 0 || len(tc.query) != 0 {
				if !reflect.DeepEqual(got.query, tc.query) {
					t.Errorf("query = %v, want %v", got.query, tc.query)
				}
			}
			if key := got.header.Get("X-TheRundown-Key"); key != testKey {
				t.Errorf("key header = %q, want the test key", key)
			}
			if tc.body != "" {
				var sent, want any
				mustDecode(string(got.body), &sent)
				mustDecode(tc.body, &want)
				if !reflect.DeepEqual(sent, want) {
					t.Errorf("body = %s, want %s", got.body, tc.body)
				}
				if ct := got.header.Get("Content-Type"); ct != "application/json" {
					t.Errorf("Content-Type = %q", ct)
				}
			} else if len(got.body) != 0 {
				t.Errorf("unexpected request body %q", got.body)
			}
			if resp == nil || resp.StatusCode != 200 || resp.Tier() != "ultra" {
				t.Errorf("response metadata = %+v", resp)
			}
			if out == nil || reflect.ValueOf(out).IsZero() && tc.hasFixture {
				t.Fatalf("no data returned")
			}
			if tc.hasFixture {
				assertNoDataLost(t, payload, out)
			}
		})
	}
}

// assertNoDataLost checks that every value of the fixture survives decoding into the models and
// encoding again: a field the models do not have, or have with the wrong type, shows up here.
func assertNoDataLost(t *testing.T, fixture []byte, decoded any) {
	t.Helper()
	again, err := json.Marshal(decoded)
	if err != nil {
		t.Fatal(err)
	}
	want, err := decodeNumbers(fixture)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeNumbers(again)
	if err != nil {
		t.Fatal(err)
	}
	var problems []string
	compareJSON("$", want, got, &problems)
	sort.Strings(problems)
	if len(problems) > 12 {
		problems = append(problems[:12], "...")
	}
	for _, p := range problems {
		t.Error(p)
	}
}
