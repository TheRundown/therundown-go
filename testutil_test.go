package therundown

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// queryPairs splits a raw query string into decoded pairs, keeping their order.
func queryPairs(raw string) [][2]string {
	if raw == "" {
		return nil
	}
	var pairs [][2]string
	for _, part := range strings.Split(raw, "&") {
		name, value, _ := strings.Cut(part, "=")
		n, _ := url.QueryUnescape(name)
		v, _ := url.QueryUnescape(value)
		pairs = append(pairs, [2]string{n, v})
	}
	return pairs
}

// compareJSON records every place where want (decoded JSON) is not carried by got. A null in
// want counts as absent. Numbers compare by value.
func compareJSON(path string, want, got any, problems *[]string) {
	switch w := want.(type) {
	case nil:
		return
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			*problems = append(*problems, fmt.Sprintf("%s: want an object, got %T", path, got))
			return
		}
		for key, value := range w {
			if value == nil {
				continue
			}
			item, present := g[key]
			if !present {
				// An empty list or object is dropped by omitempty; that loses nothing.
				if list, isList := value.([]any); isList && len(list) == 0 {
					continue
				}
				if obj, isObj := value.(map[string]any); isObj && len(obj) == 0 {
					continue
				}
				*problems = append(*problems, fmt.Sprintf("%s.%s: lost (%v)", path, key, short(value)))
				continue
			}
			compareJSON(path+"."+key, value, item, problems)
		}
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			*problems = append(*problems, fmt.Sprintf("%s: want a list of %d, got %s", path, len(w), short(got)))
			return
		}
		for i := range w {
			compareJSON(fmt.Sprintf("%s[%d]", path, i), w[i], g[i], problems)
		}
	default:
		if !sameScalar(want, got) {
			*problems = append(*problems, fmt.Sprintf("%s: want %s, got %s", path, short(want), short(got)))
		}
	}
}

// sameScalar compares two JSON scalars. A number and a string that spell the same number are
// equal, because NumberOrString and IntOrString write numeric text as a number.
func sameScalar(want, got any) bool {
	w, g := fmt.Sprint(want), fmt.Sprint(got)
	if w == g {
		return true
	}
	wf, errW := strconv.ParseFloat(w, 64)
	gf, errG := strconv.ParseFloat(g, 64)
	return errW == nil && errG == nil && wf == gf
}

// decodeNumbers decodes JSON keeping every number as its text, so large ids compare exactly.
func decodeNumbers(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	err := dec.Decode(&v)
	return v, err
}

func short(v any) string {
	s := fmt.Sprintf("%v", v)
	if len(s) > 60 {
		s = s[:60] + "..."
	}
	return s
}
