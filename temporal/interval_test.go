package temporal

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
)

func TestIntervalHalfOpenAndInfinity(t *testing.T) {
	finite := MustInterval(10, Finite(20))
	for _, point := range []int64{10, 15, 19} {
		if !finite.Contains(point) {
			t.Fatalf("expected %d in %v", point, finite)
		}
	}
	if finite.Contains(9) || finite.Contains(20) {
		t.Fatalf("half-open boundary was not respected")
	}
	open := MustInterval(math.MaxInt64-2, Infinity())
	if !open.Contains(math.MaxInt64) {
		t.Fatalf("explicit infinity must include MaxInt64")
	}
	if InclusiveEndToExclusive(math.MaxInt64) != Infinity() {
		t.Fatalf("legacy infinity sentinel must not overflow")
	}
}

func TestSubtractProducesBothFragments(t *testing.T) {
	base := MustInterval(0, Finite(100))
	fragments := base.Subtract(MustInterval(20, Finite(40)))
	if len(fragments) != 2 || fragments[0] != MustInterval(0, Finite(20)) || fragments[1] != MustInterval(40, Finite(100)) {
		t.Fatalf("unexpected fragments: %#v", fragments)
	}
}

func TestLegacyCodecInclusiveAndOpenEnd(t *testing.T) {
	legacy := []LegacyRow{
		{Key: "a", ValidFrom: 1, ValidThrough: 2, RecordedAt: 10, Value: json.RawMessage(`{"z":1,"a":2}`)},
		{Key: "a", ValidFrom: 3, ValidThrough: math.MaxInt64, RecordedAt: 10, Value: json.RawMessage(`null`)},
	}
	var buffer bytes.Buffer
	if err := EncodeLegacyV1(&buffer, legacy); err != nil {
		t.Fatal(err)
	}
	rows, err := DecodeLegacyV1(&buffer, "import", "tx", 1)
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].Valid.To != Finite(3) || !rows[1].Valid.To.Infinite {
		t.Fatalf("legacy endpoints were not converted: %#v", rows)
	}
	if rows[0].Value.String() != `{"a":2,"z":1}` {
		t.Fatalf("value is not canonical: %s", rows[0].Value.String())
	}
}
