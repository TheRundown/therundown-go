package therundown

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// Ptr returns a pointer to v. Use it to fill optional pointer fields.
func Ptr[T any](v T) *T { return &v }

// Bool returns a pointer to v, for optional boolean parameters.
func Bool(v bool) *bool { return &v }

// Int64 returns a pointer to v, for optional integer parameters. It saves the conversion that
// Ptr needs for a constant: Int64(25), not Ptr(int64(25)).
func Int64(v int64) *int64 { return &v }

// A NumberOrString is a value the API sends as a JSON number or as a JSON string. A price is
// the main case: the odds_format parameter decides whether a price arrives as a number, such
// as -110 or 1.91, or as a string, such as "10/11".
//
// The value holds the text exactly as the API sent it, so no precision is lost. Float64
// converts it when it is a number.
type NumberOrString string

// String returns the value as text: "-110", "1.91" or "10/11".
func (v NumberOrString) String() string { return string(v) }

// Float64 returns the value as a number. It returns an error when the value is not numeric,
// as with fractional odds.
func (v NumberOrString) Float64() (float64, error) {
	return strconv.ParseFloat(string(v), 64)
}

// IsNumber reports whether the value is numeric.
func (v NumberOrString) IsNumber() bool { return isJSONNumber(string(v)) }

// UnmarshalJSON accepts a JSON number or a JSON string. A JSON null leaves the value unchanged.
func (v *NumberOrString) UnmarshalJSON(data []byte) error {
	return unmarshalScalar(data, (*string)(v), "NumberOrString")
}

// MarshalJSON writes a numeric value as a JSON number and any other value as a JSON string.
func (v NumberOrString) MarshalJSON() ([]byte, error) {
	return marshalScalar(string(v))
}

// An IntOrString is a value the API sends as a JSON integer or as a JSON string, such as a
// delta cursor. The value holds the text exactly as the API sent it.
type IntOrString string

// String returns the value as text.
func (v IntOrString) String() string { return string(v) }

// Int64 returns the value as an integer. It returns an error when the value is not a whole
// number.
func (v IntOrString) Int64() (int64, error) {
	return strconv.ParseInt(string(v), 10, 64)
}

// UnmarshalJSON accepts a JSON number or a JSON string. A JSON null leaves the value unchanged.
func (v *IntOrString) UnmarshalJSON(data []byte) error {
	return unmarshalScalar(data, (*string)(v), "IntOrString")
}

// MarshalJSON writes a numeric value as a JSON number and any other value as a JSON string.
func (v IntOrString) MarshalJSON() ([]byte, error) {
	return marshalScalar(string(v))
}

// unmarshalScalar reads a JSON number or string as text. A JSON null leaves out unchanged.
func unmarshalScalar(data []byte, out *string, typeName string) error {
	text := string(bytes.TrimSpace(data))
	switch {
	case text == "" || text == "null":
	case text[0] == '"':
		return json.Unmarshal(data, out)
	case text[0] == '-' || (text[0] >= '0' && text[0] <= '9'):
		*out = text
	default:
		if len(text) > 40 {
			text = text[:40] + "..."
		}
		return fmt.Errorf("therundown: cannot read %s as a %s: want a number or a string", text, typeName)
	}
	return nil
}

// isJSONNumber reports whether text is a number as JSON writes one, such as -110 or 1.91.
func isJSONNumber(text string) bool {
	if text == "" || !(text[0] == '-' || (text[0] >= '0' && text[0] <= '9')) {
		return false
	}
	return json.Valid([]byte(text))
}

// marshalScalar writes text as a JSON number when it is one, and as a JSON string otherwise.
func marshalScalar(text string) ([]byte, error) {
	if isJSONNumber(text) {
		return []byte(text), nil
	}
	return json.Marshal(text)
}
