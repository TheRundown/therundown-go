package therundown

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestNumberOrStringDecode(t *testing.T) {
	cases := []struct {
		name, json, want string
	}{
		{"an integer", `-110`, "-110"},
		{"a positive integer", `150`, "150"},
		{"a decimal", `1.91`, "1.91"},
		{"zero", `0`, "0"},
		{"a negative decimal", `-0.5`, "-0.5"},
		{"an exponent", `1e3`, "1e3"},
		{"a string", `"10/11"`, "10/11"},
		{"a numeric string keeps its text", `"-110"`, "-110"},
		{"an empty string", `""`, ""},
		{"a string with an escape", `"a\"b"`, `a"b`},
		{"a string with unicode", `"é"`, "é"},
		{"a very large integer keeps every digit", `8343459254`, "8343459254"},
		{"an integer beyond float precision", `9007199254740993`, "9007199254740993"},
		{"a long decimal keeps every digit", `1.2345678901234567890`, "1.2345678901234567890"},
		{"a number with spaces around it", `  42  `, "42"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var v NumberOrString
			if err := json.Unmarshal([]byte(tc.json), &v); err != nil {
				t.Fatal(err)
			}
			if v.String() != tc.want {
				t.Errorf("value = %q, want %q", v, tc.want)
			}
		})
	}
	t.Run("null leaves the value unchanged", func(t *testing.T) {
		v := NumberOrString("keep")
		if err := json.Unmarshal([]byte(`null`), &v); err != nil {
			t.Fatal(err)
		}
		if v != "keep" {
			t.Errorf("value = %q, want keep", v)
		}
		if err := v.UnmarshalJSON([]byte(`null`)); err != nil || v != "keep" {
			t.Errorf("direct call: err = %v, value = %q", err, v)
		}
	})
	t.Run("a null field stays unset in a struct", func(t *testing.T) {
		var line MarketLinePriceResponse
		if err := json.Unmarshal([]byte(`{"price":null}`), &line); err != nil {
			t.Fatal(err)
		}
		if line.Price != nil || line.GetPrice() != "" {
			t.Errorf("Price = %v", line.Price)
		}
	})
	for _, bad := range []string{`true`, `false`, `{}`, `[]`, `{"a":1}`, `[1]`} {
		t.Run("rejects "+bad, func(t *testing.T) {
			v := NumberOrString("keep")
			err := json.Unmarshal([]byte(bad), &v)
			if err == nil {
				t.Fatalf("no error, value = %q", v)
			}
			if !strings.Contains(err.Error(), "NumberOrString") {
				t.Errorf("error %q does not name the type", err)
			}
			if v != "keep" {
				t.Errorf("a rejected value changed the target to %q", v)
			}
		})
	}
	t.Run("a long bad value is shortened in the error", func(t *testing.T) {
		long := `[` + strings.Repeat("1,", 100) + `1]`
		var v NumberOrString
		err := json.Unmarshal([]byte(long), &v)
		if err == nil || len(err.Error()) > 200 || !strings.Contains(err.Error(), "...") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestNumberOrStringEncode(t *testing.T) {
	cases := []struct {
		name  string
		value NumberOrString
		want  string
	}{
		{"an integer", "-110", `-110`},
		{"a decimal", "1.91", `1.91`},
		{"zero", "0", `0`},
		{"a big integer", "8343459254", `8343459254`},
		{"an exponent", "1e3", `1e3`},
		{"fractional odds", "10/11", `"10/11"`},
		{"an empty value", "", `""`},
		{"plain text", "abc", `"abc"`},
		{"a leading plus", "+5", `"+5"`},
		{"a leading zero", "007", `"007"`},
		{"a lone minus", "-", `"-"`},
		{"a leading dot", ".5", `".5"`},
		{"a trailing dot", "5.", `"5."`},
		{"two numbers", "1 2", `"1 2"`},
		{"NaN", "NaN", `"NaN"`},
		{"hex", "0x10", `"0x10"`},
		{"text with a quote", `a"b`, `"a\"b"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Errorf("Marshal(%q) = %s, want %s", string(tc.value), got, tc.want)
			}
		})
	}
	t.Run("what decodes encodes back to the same JSON", func(t *testing.T) {
		for _, in := range []string{`-110`, `1.91`, `"10/11"`, `""`, `8343459254`} {
			var v NumberOrString
			if err := json.Unmarshal([]byte(in), &v); err != nil {
				t.Fatal(err)
			}
			out, _ := json.Marshal(v)
			if string(out) != in {
				t.Errorf("round trip %s gave %s", in, out)
			}
		}
	})
}

func TestNumberOrStringMethods(t *testing.T) {
	t.Run("Float64 and IsNumber", func(t *testing.T) {
		cases := []struct {
			value    NumberOrString
			wantNum  bool
			wantF    float64
			wantText string
		}{
			{"-110", true, -110, "-110"},
			{"1.91", true, 1.91, "1.91"},
			{"0", true, 0, "0"},
			{"1e3", true, 1000, "1e3"},
			{"10/11", false, 0, "10/11"},
			{"", false, 0, ""},
			{"abc", false, 0, "abc"},
		}
		for _, tc := range cases {
			f, err := tc.value.Float64()
			if tc.wantNum {
				if err != nil || f != tc.wantF {
					t.Errorf("%q.Float64() = (%v, %v), want %v", string(tc.value), f, err, tc.wantF)
				}
			} else if err == nil {
				t.Errorf("%q.Float64() had no error", string(tc.value))
			}
			if got := tc.value.IsNumber(); got != tc.wantNum {
				t.Errorf("%q.IsNumber() = %v, want %v", string(tc.value), got, tc.wantNum)
			}
			if tc.value.String() != tc.wantText {
				t.Errorf("String() = %q", tc.value.String())
			}
		}
	})
}

func TestIntOrString(t *testing.T) {
	t.Run("decodes numbers and strings and keeps every digit", func(t *testing.T) {
		cases := map[string]string{
			`8343459254`:          "8343459254",
			`"8343459254"`:        "8343459254",
			`9007199254740993`:    "9007199254740993",
			`9223372036854775807`: "9223372036854775807",
			`"abc"`:               "abc",
			`""`:                  "",
			`-5`:                  "-5",
		}
		for in, want := range cases {
			var v IntOrString
			if err := json.Unmarshal([]byte(in), &v); err != nil {
				t.Fatalf("%s: %v", in, err)
			}
			if v.String() != want {
				t.Errorf("%s: value = %q, want %q", in, v, want)
			}
		}
	})
	t.Run("null leaves the value unchanged", func(t *testing.T) {
		v := IntOrString("keep")
		if err := json.Unmarshal([]byte(`null`), &v); err != nil || v != "keep" {
			t.Errorf("err = %v, value = %q", err, v)
		}
	})
	t.Run("rejects true, objects and lists", func(t *testing.T) {
		for _, bad := range []string{`true`, `{}`, `[]`} {
			var v IntOrString
			err := json.Unmarshal([]byte(bad), &v)
			if err == nil || !strings.Contains(err.Error(), "IntOrString") {
				t.Errorf("%s: err = %v", bad, err)
			}
		}
	})
	t.Run("encodes numeric text as a number and the rest as a string", func(t *testing.T) {
		cases := map[IntOrString]string{"8343459254": `8343459254`, "abc": `"abc"`, "": `""`, "12abc": `"12abc"`, "-3": `-3`}
		for v, want := range cases {
			got, err := json.Marshal(v)
			if err != nil || string(got) != want {
				t.Errorf("Marshal(%q) = %s (%v), want %s", string(v), got, err, want)
			}
		}
	})
	t.Run("Int64", func(t *testing.T) {
		if n, err := IntOrString("8343459254").Int64(); err != nil || n != 8343459254 {
			t.Errorf("Int64 = (%d, %v)", n, err)
		}
		if n, err := IntOrString("-7").Int64(); err != nil || n != -7 {
			t.Errorf("Int64 = (%d, %v)", n, err)
		}
		for _, bad := range []IntOrString{"", "abc", "12.5", "1e3", "99999999999999999999"} {
			if _, err := bad.Int64(); err == nil {
				t.Errorf("%q.Int64() had no error", string(bad))
			}
		}
	})
	t.Run("a futures meta carries a large delta id exactly", func(t *testing.T) {
		var meta FuturesMeta
		if err := json.Unmarshal([]byte(`{"delta_last_id":9007199254740993,"next_cursor":"c"}`), &meta); err != nil {
			t.Fatal(err)
		}
		if meta.DeltaLastID == nil || meta.DeltaLastID.String() != "9007199254740993" {
			t.Errorf("DeltaLastID = %v", meta.DeltaLastID)
		}
		out, _ := json.Marshal(meta)
		if !strings.Contains(string(out), `"delta_last_id":9007199254740993`) {
			t.Errorf("encoded = %s", out)
		}
	})
}

func TestNumberOrStringInAModel(t *testing.T) {
	t.Run("a number price", func(t *testing.T) {
		var line MarketLinePriceResponse
		if err := json.Unmarshal([]byte(`{"id":"p1","price":-110,"price_delta":-5.5,"is_main_line":true}`), &line); err != nil {
			t.Fatal(err)
		}
		if line.GetPrice() != "-110" || !line.GetPrice().IsNumber() {
			t.Errorf("price = %q", line.GetPrice())
		}
		out, err := json.Marshal(line)
		if err != nil {
			t.Fatal(err)
		}
		var back map[string]any
		mustDecode(string(out), &back)
		if back["price"] != float64(-110) || back["id"] != "p1" || back["price_delta"] != -5.5 || back["is_main_line"] != true {
			t.Errorf("encoded = %s", out)
		}
	})
	t.Run("a fractional price stays a string", func(t *testing.T) {
		var line MarketLinePriceResponse
		if err := json.Unmarshal([]byte(`{"price":"10/11"}`), &line); err != nil {
			t.Fatal(err)
		}
		if line.GetPrice() != "10/11" || line.GetPrice().IsNumber() {
			t.Errorf("price = %q", line.GetPrice())
		}
		out, _ := json.Marshal(line)
		if string(out) != `{"price":"10/11"}` {
			t.Errorf("encoded = %s", out)
		}
	})
	t.Run("a decimal price", func(t *testing.T) {
		var line MarketLinePriceResponse
		if err := json.Unmarshal([]byte(`{"price":1.91}`), &line); err != nil {
			t.Fatal(err)
		}
		if f, err := line.GetPrice().Float64(); err != nil || f != 1.91 {
			t.Errorf("Float64 = (%v, %v)", f, err)
		}
	})
	t.Run("an absent price is not written", func(t *testing.T) {
		out, _ := json.Marshal(MarketLinePriceResponse{})
		if string(out) != `{}` {
			t.Errorf("encoded = %s", out)
		}
	})
	t.Run("a bad price fails the whole model", func(t *testing.T) {
		var line MarketLinePriceResponse
		if err := json.Unmarshal([]byte(`{"price":true}`), &line); err == nil {
			t.Error("want an error")
		}
	})
}

func TestPointerHelpers(t *testing.T) {
	if p := Ptr(42); *p != 42 {
		t.Errorf("Ptr = %d", *p)
	}
	if p := Ptr("x"); *p != "x" {
		t.Errorf("Ptr = %q", *p)
	}
	if p := Ptr([]int{1}); len(*p) != 1 {
		t.Errorf("Ptr = %v", *p)
	}
	if p := Bool(true); !*p {
		t.Error("Bool(true)")
	}
	if p := Bool(false); p == nil || *p {
		t.Error("Bool(false) must be a pointer to false")
	}
	if p := Int64(0); p == nil || *p != 0 {
		t.Error("Int64(0) must be a pointer to 0")
	}
	if p := Int64(-9); *p != -9 {
		t.Errorf("Int64 = %d", *p)
	}
	if p := Ptr(1.5); *p != 1.5 {
		t.Errorf("Ptr(1.5) = %v", *p)
	}
	if p := Ptr(""); p == nil || *p != "" {
		t.Error("Ptr(\"\") must be a pointer to an empty string")
	}
	if p := Ptr("abc"); *p != "abc" {
		t.Errorf("Ptr = %q", *p)
	}
	t.Run("every call returns a new pointer", func(t *testing.T) {
		a, b := Int64(1), Int64(1)
		if a == b {
			t.Error("two calls share a pointer")
		}
		*a = 2
		if *b != 1 {
			t.Error("changing one value changed the other")
		}
		x := 5
		p := Ptr(x)
		x = 6
		if *p != 5 {
			t.Error("Ptr kept a reference to its argument")
		}
	})
}
