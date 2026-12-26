package validate

import (
	"encoding/json"
	"testing"
)

func TestInt32ExactDecimal(t *testing.T) {
	for _, n := range []json.Number{"1.0000000000000001", "1e-400", "-2147483648.00000001", "2147483648.0", "1e9999999999"} {
		if v, err := Int32("seq", &n); err == nil {
			t.Errorf("accepted %s as %d", n, v)
		}
	}
	for n, want := range map[json.Number]int32{
		"1.0": 1, "0.01E+3": 10, "214748364700e-2": Int32Max, "-2.147483648e9": Int32Min, "0e9999999999": 0,
	} {
		if v, err := Int32("width", &n); err != nil || v != want {
			t.Errorf("%s: got %d, %v, want %d", n, v, err, want)
		}
	}
}
