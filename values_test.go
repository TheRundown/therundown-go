package therundown

import (
	"encoding/json"
	"strings"
	"testing"
)

// A price or an id keeps the text it was sent as. Text that is a number is written as one.
func TestNumbersAndTextAreKeptAsSent(t *testing.T) {
	for _, tc := range []struct{ sent, text, written string }{
		{`-110`, "-110", `-110`},
		{`1.91`, "1.91", `1.91`},
		{`0`, "0", `0`},
		{`1e3`, "1e3", `1e3`},
		{`9007199254740993`, "9007199254740993", `9007199254740993`},
		{`1.2345678901234567890`, "1.2345678901234567890", `1.2345678901234567890`},
		{`"-110"`, "-110", `-110`},
		{`"10/11"`, "10/11", `"10/11"`},
		{`"a\"b"`, `a"b`, `"a\"b"`},
		{`""`, "", `""`},
		{`null`, "old", `"old"`},
		{`"+5"`, "+5", `"+5"`},
		{`"007"`, "007", `"007"`},
		{`"-"`, "-", `"-"`},
		{`".5"`, ".5", `".5"`},
		{`"5."`, "5.", `"5."`},
		{`"1 2"`, "1 2", `"1 2"`},
		{`"NaN"`, "NaN", `"NaN"`},
	} {
		price, id := NumberOrString("old"), IntOrString("old")
		for _, err := range []error{json.Unmarshal([]byte(tc.sent), &price), json.Unmarshal([]byte(tc.sent), &id)} {
			if err != nil {
				t.Errorf("%s: %v", tc.sent, err)
			}
		}
		if price.String() != tc.text || id.String() != tc.text {
			t.Errorf("%s was read as %q and %q, want %q", tc.sent, price, id, tc.text)
		}
		for _, value := range []any{price, id} {
			if written, err := json.Marshal(value); err != nil || string(written) != tc.written {
				t.Errorf("%T %q was written as %s, %v, want %s", value, tc.text, written, err, tc.written)
			}
		}
	}

	for sent, shown := range map[string]string{
		`true`:                        `true`,
		`{"a":1}`:                     `{"a":1}`,
		`[` + strings.Repeat("1", 39): `[` + strings.Repeat("1", 39),
		`[` + strings.Repeat("1", 40): `[` + strings.Repeat("1", 39) + "...",
	} {
		price, id := NumberOrString("old"), IntOrString("old")
		for kind, err := range map[string]error{"NumberOrString": price.UnmarshalJSON([]byte(sent)), "IntOrString": id.UnmarshalJSON([]byte(sent))} {
			if want := "therundown: cannot read " + shown + " as a " + kind + ": want a number or a string"; err == nil || err.Error() != want {
				t.Errorf("err = %v, want %s", err, want)
			}
		}
		if price != "old" || id != "old" {
			t.Errorf("%s changed the value to %q and %q", sent, price, id)
		}
	}
}

func TestNumbersOfAValue(t *testing.T) {
	for _, tc := range []struct {
		text     string
		isNumber bool
		// nil for a value that has none
		float, whole any
	}{
		{"-110", true, -110.0, int64(-110)},
		{"8343459254", true, 8343459254.0, int64(8343459254)},
		{"1.91", true, 1.91, nil},
		{"99999999999999999999", true, 1e20, nil},
		{"10/11", false, nil, nil},
		{"", false, nil, nil},
	} {
		var float, whole any
		if f, err := NumberOrString(tc.text).Float64(); err == nil {
			float = f
		}
		if n, err := IntOrString(tc.text).Int64(); err == nil {
			whole = n
		}
		if isNumber := NumberOrString(tc.text).IsNumber(); isNumber != tc.isNumber || float != tc.float || whole != tc.whole {
			t.Errorf("%q: IsNumber = %v, Float64 = %v, Int64 = %v", tc.text, isNumber, float, whole)
		}
	}
}

func TestAPriceInAModel(t *testing.T) {
	for _, text := range []string{`{"price":-110}`, `{"price":1.91}`, `{"price":"10/11"}`, `{}`} {
		var line MarketLinePriceResponse
		if err := json.Unmarshal([]byte(text), &line); err != nil {
			t.Errorf("%s: %v", text, err)
		}
		if again, err := json.Marshal(line); err != nil || string(again) != text {
			t.Errorf("%s was written as %s, %v", text, again, err)
		}
	}
}
