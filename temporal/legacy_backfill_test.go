package temporal

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestDecodeLegacyBackfillPreservesTimesAndStableIDs(t *testing.T) {
	legacy := []LegacyRow{
		{Key: "a", ValidFrom: 1, ValidThrough: 2, RecordedAt: 10, Value: json.RawMessage(`{"z":1,"a":2}`)},
		{Key: "a", ValidFrom: 3, ValidThrough: math.MaxInt64, RecordedAt: 10, Value: json.RawMessage(`null`), Deleted: true},
		{Key: "b", ValidFrom: -5, ValidThrough: 5, RecordedAt: -3, Value: json.RawMessage(`"x"`)},
	}
	var buffer bytes.Buffer
	if err := EncodeLegacyV1(&buffer, legacy); err != nil {
		t.Fatal(err)
	}
	data := buffer.Bytes()
	first, err := DecodeLegacyBackfill(bytes.NewReader(data), "job")
	if err != nil {
		t.Fatal(err)
	}
	second, err := DecodeLegacyBackfill(bytes.NewReader(data), "job")
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(first))
	}
	for i := range first {
		if first[i].ID != second[i].ID {
			t.Fatalf("row %d identity not stable across decodes: %s vs %s", i, first[i].ID, second[i].ID)
		}
	}
	byKey := map[string][]Row{}
	for _, row := range first {
		byKey[row.Key] = append(byKey[row.Key], row)
	}
	a := byKey["a"]
	if len(a) != 2 {
		t.Fatalf("expected two a rows, got %d", len(a))
	}
	if a[0].Valid != MustInterval(1, Finite(3)) || a[0].Recorded != MustInterval(10, Infinity()) {
		t.Fatalf("first legacy interval/time not preserved: %#v %#v", a[0].Valid, a[0].Recorded)
	}
	if a[0].Value.String() != `{"a":2,"z":1}` {
		t.Fatalf("value not canonical: %s", a[0].Value.String())
	}
	if !a[1].Valid.To.Infinite || !a[1].Tombstone || a[1].Recorded.From != 10 {
		t.Fatalf("open-end/tombstone/record time wrong: %#v", a[1])
	}
	b := byKey["b"][0]
	if b.Valid != MustInterval(-5, Finite(6)) || b.Recorded.From != -3 {
		t.Fatalf("negative record time or inclusive conversion wrong: %#v", b)
	}
	if b.RequestID != "job" {
		t.Fatalf("template request identity not carried: %q", b.RequestID)
	}
}

func TestDecodeLegacyBackfillRejectsWrongFormat(t *testing.T) {
	_, err := DecodeLegacyBackfill(strings.NewReader(`{"format":"something-else","rows":[]}`), "job")
	if err == nil {
		t.Fatal("expected format rejection")
	}
}
