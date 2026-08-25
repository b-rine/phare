// Package validate holds the ingest contract's field-level rules. They exist as
// standalone primitives rather than struct tags because the same rule (no NUL,
// no non-finite float) has to be applied both to typed fields and to arbitrary
// caller-supplied JSON objects.
package validate

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	Int32Min = -(1 << 31)
	Int32Max = (1 << 31) - 1
)

// Error is a validation failure. Every one of these becomes a 422 (except a run
// id too wide for its column, which the API layer turns into a 404).
type Error struct{ Msg string }

func (e *Error) Error() string { return e.Msg }

func errf(format string, args ...any) error {
	return &Error{Msg: fmt.Sprintf(format, args...)}
}

// Text rejects the NUL character. Postgres text and jsonb strings cannot hold
// one, but JSON can encode it as a backslash-u escape, so it arrives here as a
// perfectly valid Go string and would otherwise fail at the insert as a 500.
func Text(field, s string) error {
	if strings.ContainsRune(s, 0) {
		return errf("%s must not contain NUL characters", field)
	}
	return nil
}

// Float requires a present, finite value. Absence and an explicit null are the
// same rejection, matching Pydantic's treatment of a required field.
//
// Non-finite values are mostly caught earlier: encoding/json rejects the bare
// NaN/Infinity tokens as invalid JSON and returns a range error for literals
// like 1e999. This is the backstop for the paths that decode into any.
func Float(field string, v *float64) (float64, error) {
	if v == nil {
		return 0, errf("%s is required", field)
	}
	if math.IsNaN(*v) || math.IsInf(*v, 0) {
		return 0, errf("%s must be a finite number", field)
	}
	return *v, nil
}

// OptionalFloat allows absence and null but not a non-finite value.
func OptionalFloat(field string, v *float64) (*float64, error) {
	if v == nil {
		return nil, nil
	}
	if math.IsNaN(*v) || math.IsInf(*v, 0) {
		return nil, errf("%s must be a finite number", field)
	}
	return v, nil
}

// Int32 requires a present integer inside the range of a Postgres `integer`.
// An integral JSON float (1.0) is accepted and a fractional one is not, which
// is what the reference implementation's Pydantic models do.
func Int32(field string, n *json.Number) (int32, error) {
	if n == nil {
		return 0, errf("%s is required", field)
	}
	v, err := integer(n.String())
	if err != nil {
		return 0, errf("%s must be an integer", field)
	}
	if v < Int32Min || v > Int32Max {
		return 0, errf("%s must be between %d and %d", field, Int32Min, Int32Max)
	}
	return int32(v), nil
}

// integer parses a JSON number that must denote a whole number. An integral
// float (1.0) is accepted and a fractional one is not, matching the reference
// implementation's Pydantic models.
//
// The float path is bounded strictly rather than against MaxInt64: float64
// cannot represent 2^63-1, so `f > math.MaxInt64` is false for f == 2^63 and the
// subsequent int64(f) conversion would be implementation-defined. Comparing
// against 2^63 as a float is exact.
func integer(s string) (int64, error) {
	if v, err := strconv.ParseInt(s, 10, 64); err == nil {
		return v, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return 0, fmt.Errorf("not an integer")
	}
	const twoPow63 = float64(1 << 63)
	if f >= twoPow63 || f < -twoPow63 {
		return 0, fmt.Errorf("out of range")
	}
	return int64(f), nil
}

// ParseInt32Path parses a path parameter that fills an `integer` column.
// The bool reports whether the value is representable: a wider id names no row,
// which the caller renders as 404 rather than an error, so that an unnameable
// run is indistinguishable from any other absent one.
func ParseInt32Path(s string) (id int32, representable bool, err error) {
	v, perr := strconv.ParseInt(s, 10, 64)
	if perr != nil {
		// An integer too wide for int64 is still an integer, and still names no
		// run: the reference implementation parses it into an unbounded Python
		// int and answers 404. Letting Go's parser width become an observable
		// contract edge would make 2^63 behave differently from 2^31.
		if errors.Is(perr, strconv.ErrRange) {
			return 0, false, nil
		}
		// Not an integer at all — a malformed path parameter, not an absent row.
		return 0, true, errf("run_id must be an integer")
	}
	if v < Int32Min || v > Int32Max {
		return 0, false, nil
	}
	return int32(v), true, nil
}

// JSONObject validates a caller-supplied JSON object destined for a jsonb
// column: every nested string (key or value) must be NUL-free and every nested
// number must be finite. jsonb can store neither, so an unvalidated write is a
// 500 rather than a stored value.
//
// Returns the canonical bytes to store; nil means SQL NULL.
func JSONObject(field string, raw json.RawMessage) ([]byte, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, errf("%s is not valid JSON", field)
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, errf("%s must be a JSON object", field)
	}
	if err := walk(field, obj); err != nil {
		return nil, err
	}
	// Store the *validated* value, never the caller's bytes. The two can differ
	// — duplicate keys (the decoder keeps the last), invalid UTF-8 and lone
	// surrogate escapes (the decoder substitutes U+FFFD) — and every such
	// disagreement is something jsonb refuses, which would be a 500 mid-
	// transaction. Nothing is lost by normalising: jsonb reorders keys and
	// renormalises numbers on storage anyway.
	normalised, err := json.Marshal(obj)
	if err != nil {
		return nil, errf("%s could not be normalised for storage", field)
	}
	return normalised, nil
}

func walk(field string, node any) error {
	switch n := node.(type) {
	case map[string]any:
		for k, v := range n {
			if strings.ContainsRune(k, 0) {
				return errf("%s must not contain NUL characters", field)
			}
			if err := walk(field, v); err != nil {
				return err
			}
		}
	case []any:
		for _, v := range n {
			if err := walk(field, v); err != nil {
				return err
			}
		}
	case string:
		if strings.ContainsRune(n, 0) {
			return errf("%s must not contain NUL characters", field)
		}
	case json.Number:
		f, err := n.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return errf("%s must not contain NaN or Infinity", field)
		}
	}
	return nil
}

// BlobRef enforces the content-addressed shape the frame stream requires. Phare
// stores no blobs, so this checks the shape only — see the README's
// "Deviations" section.
func BlobRef(s string) error {
	const prefix = "sha256:"
	if len(s) != len(prefix)+64 || !strings.HasPrefix(s, prefix) {
		return errf("blob_ref must match ^sha256:[0-9a-f]{64}$")
	}
	for _, c := range s[len(prefix):] {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return errf("blob_ref must match ^sha256:[0-9a-f]{64}$")
		}
	}
	return nil
}

// NoLoneSurrogates rejects a \uD800-\uDFFF escape that is not part of a valid
// surrogate pair. encoding/json silently substitutes U+FFFD for one, so without
// this check a text column stores a value the caller never sent and a jsonb
// column disagrees with the bytes that were validated. It is the escaped
// counterpart of the raw invalid-UTF-8 check, which cannot see it: the escape
// itself is perfectly valid UTF-8.
func NoLoneSurrogates(raw []byte) error {
	for i := 0; i+5 < len(raw); i++ {
		if raw[i] != '\\' || raw[i+1] != 'u' {
			continue
		}
		if backslashesBefore(raw, i)%2 == 1 {
			continue // the backslash is itself escaped
		}
		cp, ok := hex4(raw[i+2 : i+6])
		if !ok {
			continue
		}
		switch {
		case cp >= 0xD800 && cp <= 0xDBFF:
			low, ok := hex4At(raw, i+6)
			if !ok || low < 0xDC00 || low > 0xDFFF {
				return errf("request body contains an unpaired UTF-16 surrogate escape")
			}
			i += 11
		case cp >= 0xDC00 && cp <= 0xDFFF:
			return errf("request body contains an unpaired UTF-16 surrogate escape")
		}
	}
	return nil
}

func backslashesBefore(raw []byte, i int) int {
	n := 0
	for j := i - 1; j >= 0 && raw[j] == '\\'; j-- {
		n++
	}
	return n
}

func hex4At(raw []byte, i int) (int, bool) {
	if i+5 >= len(raw) || raw[i] != '\\' || raw[i+1] != 'u' {
		return 0, false
	}
	return hex4(raw[i+2 : i+6])
}

func hex4(b []byte) (int, bool) {
	v := 0
	for _, c := range b {
		switch {
		case c >= '0' && c <= '9':
			v = v*16 + int(c-'0')
		case c >= 'a' && c <= 'f':
			v = v*16 + int(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v = v*16 + int(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}
