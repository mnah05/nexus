package consensus

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestCommandMarshalUnmarshal(t *testing.T) {
	cases := []Command{
		{Op: OpSet, Key: "name", Value: "nauman"},
		{Op: OpSet, Key: "empty_val", Value: ""},
		{Op: OpSet, Key: "unicode", Value: "hello 🌍\r\nline2"},
		{Op: OpDel, Key: "name"},
	}

	for _, want := range cases {
		data, err := MarshalCommand(want)
		if err != nil {
			t.Fatalf("MarshalCommand(%+v) failed: %v", want, err)
		}
		got, err := UnmarshalCommand(data)
		if err != nil {
			t.Fatalf("UnmarshalCommand(%s) failed: %v", data, err)
		}
		if got != want {
			t.Fatalf("roundtrip mismatch: got %+v, want %+v", got, want)
		}
		if want.Op == OpDel && bytes.Contains(data, []byte(`"value"`)) {
			t.Fatalf("expected DEL command to omit empty value, got %s", data)
		}
	}
}

func TestCommandValidationRejectsInvalid(t *testing.T) {
	invalid := []Command{
		{Op: "", Key: "k", Value: "v"},
		{Op: "PUT", Key: "k", Value: "v"},
		{Op: "NOOP"},
		{Op: OpSet, Key: "", Value: "v"},
		{Op: OpDel, Key: ""},
		{Op: OpDel, Key: "k", Value: "unexpected"},
	}
	for _, cmd := range invalid {
		if _, err := MarshalCommand(cmd); err == nil {
			t.Fatalf("expected error marshaling invalid command %+v", cmd)
		}
	}

	rawInvalid := []string{
		`{"op":"SET","key":"k","extra":1}`,
		`{"op":"SET","key":"k"} trailing`,
		`{"op":"DEL","key":"k","value":"x"}`,
		`{"op":"NOOP"}`,
		"{\"op\":\"SET\",\"key\":\"\xff\"}",
	}
	for _, raw := range rawInvalid {
		if _, err := UnmarshalCommand([]byte(raw)); err == nil {
			t.Fatalf("expected error unmarshaling invalid payload %q", raw)
		}
	}

	// Example serialized command from specification.
	var spec Command
	if err := json.Unmarshal([]byte(`{"op":"SET","key":"name","value":"nauman"}`), &spec); err != nil {
		t.Fatal(err)
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec command failed validation: %v", err)
	}
}
