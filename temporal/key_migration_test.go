package temporal

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"sort"
	"strings"
	"testing"
)

func TestKMigKeyCanonicalEncodingKeepsPlainKeys(t *testing.T) {
	plain := []string{"price/A", "status/B", "key-1_2.3", "a b c", "~!@#$%^&*()", "x"}
	for _, raw := range plain {
		k, err := NewKey([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		if got := k.Encode(); got != raw {
			t.Fatalf("plain key %q encoded as %q", raw, got)
		}
		parsed, err := ParseKey(raw)
		if err != nil {
			t.Fatalf("ParseKey(%q): %v", raw, err)
		}
		if parsed.Compare(k) != 0 {
			t.Fatalf("plain key round trip mismatch: %q vs %q", parsed, k)
		}
		canonical, err := CanonicalKey(raw)
		if err != nil || canonical != raw {
			t.Fatalf("CanonicalKey(%q) = %q, %v", raw, canonical, err)
		}
	}
}

func TestKMigBinaryKeysRoundTripUnambiguously(t *testing.T) {
	cases := [][]byte{
		{0x00},
		{0x00, 0x01, 0x02},
		{0xff, 0xfe, 0x80, 0x7f},
		[]byte("b64:"),
		[]byte("b64:abc"),
		[]byte("b64:YjY0OmFiYw"),
		{0x00, 'b', '6', '4', ':', 0xff},
		[]byte("caf\xc3\xa9"), // valid UTF-8 but contains non-ASCII -> escaped
		{0x01, 0x02, 0x03, 0x04, 0x05},
	}
	for _, raw := range cases {
		k, err := NewKey(raw)
		if err != nil {
			t.Fatal(err)
		}
		encoded := k.Encode()
		if encoded == "" {
			t.Fatalf("empty encoding for %x", raw)
		}
		if !bytes.HasPrefix([]byte(encoded), []byte(binaryKeyPrefix)) {
			t.Fatalf("unsafe key %x must use b64: encoding, got %q", raw, encoded)
		}
		parsed, err := ParseKey(encoded)
		if err != nil {
			t.Fatalf("ParseKey(%q) for raw %x: %v", encoded, raw, err)
		}
		if parsed.Compare(k) != 0 {
			t.Fatalf("round trip mismatch for raw %x: encoded=%q parsed=%x", raw, encoded, parsed)
		}
		// Canonicalization of the canonical form is the same string.
		again, err := CanonicalKey(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if again != encoded {
			t.Fatalf("canonical form not idempotent: %q -> %q", encoded, again)
		}
		// JSON marshaling uses the same encoding and survives a round trip.
		data, err := json.Marshal(k)
		if err != nil {
			t.Fatal(err)
		}
		var decoded Key
		if err := json.Unmarshal(data, &decoded); err != nil {
			t.Fatalf("Key JSON round trip for %x: %v (data=%s)", raw, err, data)
		}
		if decoded.Compare(k) != 0 {
			t.Fatalf("JSON round trip mismatch for %x", raw)
		}
	}
}

func TestKMigLiteralB64PrefixIsDoubleEncoded(t *testing.T) {
	// A raw key whose bytes are literally "b64:abc" must not be decoded as
	// the binary payload "abc"; its wire form wraps the whole raw string.
	raw := []byte("b64:abc")
	k := Key(raw)
	encoded := k.Encode()
	if encoded == "b64:abc" {
		t.Fatalf("literal b64: key must be escaped, got %q", encoded)
	}
	want := binaryKeyPrefix + base64.RawURLEncoding.EncodeToString(raw)
	if encoded != want {
		t.Fatalf("encoded = %q want %q", encoded, want)
	}
	parsed, err := ParseKey(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal([]byte(parsed), raw) {
		t.Fatalf("literal prefix key did not round trip: %x", parsed)
	}
	// The naive single-layer form decodes to different bytes and must not be
	// accepted as the same logical key.
	naive, err := ParseKey("b64:abc")
	if err == nil && naive.Compare(k) == 0 {
		t.Fatalf("naive b64:abc collided with literal key b64:abc")
	}
}

func TestKMigEncodedKeysSortByRawBytes(t *testing.T) {
	rawKeys := []Key{
		Key{'z'},
		Key{0x00},
		Key{'h'}, // 0x68
		Key{0xd0},
		Key{'a', 'a'},
		Key{0x00, 0x01},
		Key("b64:zone"),
		Key{0xff},
		Key{'A'},
	}
	encoded := make([]string, len(rawKeys))
	for i, k := range rawKeys {
		encoded[i] = k.Encode()
	}
	sorted, err := SortEncodedKeys(encoded)
	if err != nil {
		t.Fatal(err)
	}
	decoded := make([]Key, len(sorted))
	for i, s := range sorted {
		k, err := ParseKey(s)
		if err != nil {
			t.Fatal(err)
		}
		decoded[i] = k
	}
	expected := append([]Key(nil), rawKeys...)
	sort.Slice(expected, func(i, j int) bool { return expected[i].Compare(expected[j]) < 0 })
	for i := range expected {
		if decoded[i].Compare(expected[i]) != 0 {
			t.Fatalf("raw order mismatch at %d: got %x want %x (order=%v)", i, decoded[i], expected[i], sorted)
		}
	}
	// The tricky cross-alphabet pair: encoded string order is NOT raw order.
	hEncoded := Key{'h'}.Encode() // "b64:aA"-style
	d0Encoded := Key{0xd0}.Encode()
	if hEncoded < d0Encoded {
		t.Fatalf("test setup assumed encoded order differs; %q < %q", hEncoded, d0Encoded)
	}
	if CompareEncodedKeys(hEncoded, d0Encoded) >= 0 {
		t.Fatalf("CompareEncodedKeys must order raw 0x68 before 0xd0")
	}
}

func TestKMigPrefixRangeFiltersByRawBytes(t *testing.T) {
	keys := []string{
		Key{0x00, 'a'}.Encode(),
		Key{0x00, 'b'}.Encode(),
		Key{0x01, 'a'}.Encode(),
		Key("abc").Encode(),
		Key("b64:zone").Encode(),
		Key{0x00}.Encode(),
	}
	matched, err := PrefixRange(keys, Key{0x00}.Encode())
	if err != nil {
		t.Fatal(err)
	}
	var gotRaw []string
	for _, encoded := range matched {
		k, err := ParseKey(encoded)
		if err != nil {
			t.Fatal(err)
		}
		gotRaw = append(gotRaw, string(k))
	}
	want := []string{"\x00", "\x00a", "\x00b"}
	if strings.Join(gotRaw, "|") != strings.Join(want, "|") {
		t.Fatalf("NUL prefix matches = %q want %q", gotRaw, want)
	}

	// Prefix that is itself the literal bytes "b64:" matches only the raw
	// key beginning with those bytes, via its double-encoded wire form.
	prefixEncoded := Key([]byte("b64:")).Encode()
	matched, err = PrefixRange(keys, prefixEncoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(matched) != 1 {
		t.Fatalf("expected exactly one literal b64:-prefixed key, got %v", matched)
	}
	k, err := ParseKey(matched[0])
	if err != nil {
		t.Fatal(err)
	}
	if string(k) != "b64:zone" {
		t.Fatalf("prefix match returned %q", k)
	}
}

func TestKMigLegacyCanonicalKeyPreservesRawPrefixMarker(t *testing.T) {
	// An old checkpoint/v1 key string "b64:abc" was the literal logical key.
	canonical := LegacyCanonicalKey("b64:abc")
	parsed, err := ParseKey(canonical)
	if err != nil {
		t.Fatal(err)
	}
	if string(parsed) != "b64:abc" {
		t.Fatalf("legacy key identity changed: canonical=%q parsed=%q", canonical, parsed)
	}
	if canonical == "b64:abc" {
		t.Fatalf("legacy special key should be canonicalized to double-encoded form")
	}
	// Ordinary keys are untouched by the legacy upgrade rule.
	if got := LegacyCanonicalKey("price/A"); got != "price/A" {
		t.Fatalf("plain legacy key changed: %q", got)
	}
	// A legacy JSON-escaped NUL key keeps its raw bytes as identity.
	nul := LegacyCanonicalKey("a\x00b")
	parsed, err = ParseKey(nul)
	if err != nil {
		t.Fatal(err)
	}
	if string(parsed) != "a\x00b" {
		t.Fatalf("legacy NUL key identity changed: %q", parsed)
	}
}
