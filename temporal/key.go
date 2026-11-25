package temporal

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"sort"
	"strings"
)

// Key is the binary-safe representation used by import/export helpers. The
// production row model keeps its encoded string so existing JSON clients stay
// simple and byte ordering remains explicit.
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
