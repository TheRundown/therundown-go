package therundown

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// A contractCase is one sample call and the request it must produce.
type contractCase struct {
	id, name string
	method   string
	path     string
	query    [][2]string
	body     string
	call     func(ctx context.Context, c *Client) (any, *Response, error)
}

// mustDecode decodes JSON that a test wrote. Every number keeps its text.
func mustDecode(text string, into any) {
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	if err := decoder.Decode(into); err != nil {
		panic(err)
	}
}

func TestContract(t *testing.T) {
	if len(contractCases) != 82 {
		t.Fatalf("got %d contract cases, want 82", len(contractCases))
	}
	for _, tc := range contractCases {
		t.Run(tc.id, func(t *testing.T) {
			fixture, err := os.ReadFile("testdata/fixtures/" + tc.id + ".json")
			if err != nil {
				t.Fatal(err)
			}
			server := newServer(t, answer(200, string(fixture)))
			out, _, err := tc.call(background, server.client())
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}

			request := server.requests()[0]
			target, contentType := tc.path, ""
			for i, pair := range tc.query {
				target += map[bool]string{true: "?", false: "&"}[i == 0] + pair[0] + "=" + url.QueryEscape(pair[1])
			}
			if request.Method != tc.method || request.RequestURI != target {
				t.Errorf("request = %s %s\n   want %s %s", request.Method, request.RequestURI, tc.method, target)
			}
			if tc.body != "" {
				contentType = "application/json"
				var sent, want any
				mustDecode(request.body, &sent)
				mustDecode(tc.body, &want)
				if !reflect.DeepEqual(sent, want) {
					t.Errorf("body = %s, want %s", request.body, tc.body)
				}
			}
			if got := request.Header.Get("Content-Type"); got != contentType {
				t.Errorf("Content-Type = %q, want %q", got, contentType)
			}

			// A field that the models lack, or have with another type, is gone when the data is
			// encoded again.
			again, err := json.Marshal(out)
			if err != nil {
				t.Fatal(err)
			}
			var want, got any
			mustDecode(string(fixture), &want)
			mustDecode(string(again), &got)
			for _, loss := range lost("$", want, got) {
				t.Error(loss)
			}
		})
	}
}

// lost lists the values of want that got does not carry. Empty values may be missing.
func lost(path string, want, got any) []string {
	var out []string
	switch want := want.(type) {
	case nil:
	case map[string]any:
		object, _ := got.(map[string]any)
		for name, value := range want {
			out = append(out, lost(path+"."+name, value, object[name])...)
		}
	case []any:
		list, _ := got.([]any)
		if len(list) != len(want) {
			return []string{fmt.Sprintf("%s: %d items became %d", path, len(want), len(list))}
		}
		for i, value := range want {
			out = append(out, lost(fmt.Sprintf("%s[%d]", path, i), value, list[i])...)
		}
	default:
		// The same number may be written in another way, such as "-110" for -110.
		a, notA := strconv.ParseFloat(fmt.Sprint(want), 64)
		b, notB := strconv.ParseFloat(fmt.Sprint(got), 64)
		if fmt.Sprint(want) != fmt.Sprint(got) && (notA != nil || notB != nil || a != b) {
			out = []string{fmt.Sprintf("%s: %v became %v", path, want, got)}
		}
	}
	return out
}
