package temporal

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Key is the binary-safe representation of a logical key: its exact original
// bytes. The row, index, and protocol layers carry keys as strings in the
// canonical encoding returned by Key.Encode, which keeps ordinary string keys
// byte-for-byte identical to the pre-migration model while giving NUL bytes,
// non-UTF-8 bytes, and literal "b64:"-prefixed keys an unambiguous wire form.
type Key []byte

const binaryKeyPrefix = "b64:"

func NewKey(raw []byte) (Key, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("key cannot be empty")
	}
	copyRaw := append([]byte(nil), raw...)
	return Key(copyRaw), nil
}

func ParseKey(encoded string) (Key, error) {
	if encoded == "" {
		return nil, fmt.Errorf("key cannot be empty")
	}
	if !strings.HasPrefix(encoded, binaryKeyPrefix) {
		return NewKey([]byte(encoded))
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(encoded, binaryKeyPrefix))
	if err != nil {
		return nil, fmt.Errorf("decode binary key: %w", err)
	}
	return NewKey(raw)
}

func (k Key) Encode() string {
	if len(k) == 0 {
		return ""
	}
	if printableKey(k) && !bytes.HasPrefix(k, []byte(binaryKeyPrefix)) {
		return string(k)
	}
	return binaryKeyPrefix + base64.RawURLEncoding.EncodeToString(k)
}

func (k Key) Clone() Key { return append(Key(nil), k...) }

func (k Key) Compare(other Key) int { return bytes.Compare(k, other) }

func (k Key) HasPrefix(prefix Key) bool { return bytes.HasPrefix(k, prefix) }

// MarshalJSON encodes a Key with the same canonical wire rule as Encode so a
// Key value embedded in any JSON payload is binary-safe and round-trippable.
func (k Key) MarshalJSON() ([]byte, error) {
	return json.Marshal(k.Encode())
}

// UnmarshalJSON accepts the canonical string form produced by Encode/MarshalJSON.
func (k *Key) UnmarshalJSON(data []byte) error {
	var encoded string
	if err := json.Unmarshal(data, &encoded); err != nil {
		return err
	}
	parsed, err := ParseKey(encoded)
	if err != nil {
		return err
	}
	*k = parsed
	return nil
}

// CanonicalKey normalizes a key string arriving at a system boundary (JSON
// command field, Go API argument, or already-canonical stored key) into the
// canonical internal representation. A leading "b64:" marker is decoded as the
// binary wire form; any other string is taken as its raw bytes. The result is
// idempotent: CanonicalKey(CanonicalKey(s)) == CanonicalKey(s).
func CanonicalKey(encoded string) (string, error) {
	key, err := ParseKey(encoded)
	if err != nil {
		return "", err
	}
	return key.Encode(), nil
}

// LegacyCanonicalKey upgrades a key string read from a pre-migration artifact
// (checkpoint v2, journal v2, export v1, or the v1 row/journal codecs). The
// old model stored key strings as their raw bytes and never interpreted the
// "b64:" marker, so a legacy key literally beginning with "b64:" must be
// re-encoded as raw bytes (double-wrapped on the wire) rather than decoded.
func LegacyCanonicalKey(raw string) string {
	return Key([]byte(raw)).Encode()
}

// CompareEncodedKeys orders canonical encoded key strings by the original raw
// bytes they denote. It is the total order used by rows, indexes, receipts,
// and listings so binary keys sort exactly as their bytes do. For strings that
// are not valid canonical encodings it falls back to byte-wise string order,
// keeping the comparator total.
func CompareEncodedKeys(a, b string) int {
	ka, errA := ParseKey(a)
	kb, errB := ParseKey(b)
	if errA != nil || errB != nil {
		return strings.Compare(a, b)
	}
	return ka.Compare(kb)
}

// SortCanonicalKeys sorts encoded key strings in place by raw-byte order.
func SortCanonicalKeys(keys []string) {
	sort.SliceStable(keys, func(i, j int) bool {
		return CompareEncodedKeys(keys[i], keys[j]) < 0
	})
}

func printableKey(value []byte) bool {
	for _, character := range value {
		if character < 0x20 || character > 0x7e {
			return false
		}
	}
	return true
}

func SortEncodedKeys(keys []string) ([]string, error) {
	type decoded struct {
		encoded string
		key     Key
	}
	values := make([]decoded, len(keys))
	for idx, encoded := range keys {
		key, err := ParseKey(encoded)
		if err != nil {
			return nil, fmt.Errorf("key %d: %w", idx, err)
		}
		values[idx] = decoded{encoded: encoded, key: key}
	}
	sort.SliceStable(values, func(i, j int) bool {
		comparison := values[i].key.Compare(values[j].key)
		if comparison != 0 {
			return comparison < 0
		}
		return values[i].encoded < values[j].encoded
	})
	out := make([]string, len(values))
	for idx, value := range values {
		out[idx] = value.encoded
	}
	return out, nil
}

func PrefixRange(keys []string, encodedPrefix string) ([]string, error) {
	prefix, err := ParseKey(encodedPrefix)
	if err != nil {
		return nil, err
	}
	var matched []string
	for _, encoded := range keys {
		key, err := ParseKey(encoded)
		if err != nil {
			return nil, err
		}
		if key.HasPrefix(prefix) {
			matched = append(matched, encoded)
		}
	}
	return SortEncodedKeys(matched)
}
