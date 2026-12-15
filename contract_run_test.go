package therundown

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"testing"
)

const testKey = "test-key-123"

// A contractCase is one sample call and the request it must produce.
type contractCase struct {
	id, name string
	method   string
	path     string
	query    [][2]string
	body     string
	call     func(ctx context.Context, c *Client) (any, *Response, error)
}

func mustDecode(text string, into any) {
	if err := json.Unmarshal([]byte(text), into); err != nil {
		panic(err)
	}
}

func TestContract(t *testing.T) {
	if len(contractCases) != 82 {
		t.Fatalf("got %d contract cases, want 82", len(contractCases))
	}
	for _, tc := range contractCases {
		t.Run(tc.id, func(t *testing.T) {
			payload, err := os.ReadFile(filepath.Join("testdata", "fixtures", tc.id+".json"))
			if err != nil {
				t.Fatal(err)
			}
			srv := newScripted(t, &reply{body: string(payload), header: map[string]string{"X-Tier": "ultra"}})
			client := NewClient(WithAPIKey(testKey), WithBaseURL(srv.URL), WithMaxRetries(0))

			out, resp, err := tc.call(context.Background(), client)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			got := srv.only(t)
			if got.Method != tc.method || got.Path != tc.path {
				t.Errorf("request = %s %s, want %s %s", got.Method, got.Path, tc.method, tc.path)
			}
			if !slices.Equal(got.Query, tc.query) {
				t.Errorf("query = %v, want %v", got.Query, tc.query)
			}
			if key := got.Header.Get("X-TheRundown-Key"); key != testKey {
				t.Errorf("key header = %q, want the test key", key)
			}
			if tc.body != "" {
				var sent, want any
				mustDecode(string(got.Body), &sent)
				mustDecode(tc.body, &want)
				if !reflect.DeepEqual(sent, want) {
					t.Errorf("body = %s, want %s", got.Body, tc.body)
				}
				if ct := got.Header.Get("Content-Type"); ct != "application/json" {
					t.Errorf("Content-Type = %q", ct)
				}
			} else if len(got.Body) != 0 || got.Header.Get("Content-Type") != "" {
				t.Errorf("unexpected request body %q with Content-Type %q", got.Body, got.Header.Get("Content-Type"))
			}
			if resp == nil || resp.StatusCode != 200 || resp.Tier() != "ultra" {
				t.Errorf("response metadata = %+v", resp)
			}
			if out == nil || reflect.ValueOf(out).IsZero() {
				t.Fatalf("no data returned")
			}
			assertNoDataLost(t, payload, out)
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
