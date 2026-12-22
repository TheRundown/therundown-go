package therundown

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
)

// A contractCase is one call and the request it must send: `GET /path?name=value` with decoded
// values, then a space and the JSON body if it has one.
type contractCase struct {
	id, request string
	call        func(c *Client) (any, *Response, error)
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
	for _, tc := range contractCases {
		t.Run(tc.id, func(t *testing.T) {
			fixture, err := os.ReadFile("testdata/fixtures/" + tc.id + ".json")
			if err != nil {
				t.Fatal(err)
			}
			server := newServer(t, answer(200, string(fixture)))
			out, _, err := tc.call(server.client())
			if err != nil {
				t.Fatal(err)
			}

			request := server.requests()[0]
			target, err := url.QueryUnescape(request.RequestURI)
			if err != nil {
				t.Fatal(err)
			}
			sent, contentType := request.Method+" "+target, ""
			if request.body != "" {
				// Sorted by key, like the body in tc.request.
				var body any
				mustDecode(request.body, &body)
				sorted, err := json.Marshal(body)
				if err != nil {
					t.Fatal(err)
				}
				sent, contentType = sent+" "+string(sorted), "application/json"
			}
			if sent != tc.request {
				t.Errorf("request = %s\n   want %s", sent, tc.request)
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
