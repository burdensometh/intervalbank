package temporal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Value is canonical JSON. Keeping its canonical bytes in the model makes
// equality, request hashing, audit receipts, and coalescing agree.
type Value struct {
	Raw json.RawMessage `json:"raw"`
}

func NewValue(raw json.RawMessage) (Value, error) {
	if len(raw) == 0 {
		raw = json.RawMessage("null")
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return Value{}, fmt.Errorf("invalid JSON value: %w", err)
	}
	canonical, err := canonicalJSON(decoded)
	if err != nil {
		return Value{}, err
	}
	return Value{Raw: canonical}, nil
}

func MustValue(text string) Value {
	v, err := NewValue(json.RawMessage(text))
	if err != nil {
		panic(err)
	}
	return v
}

func (v Value) Equal(other Value) bool { return string(v.Raw) == string(other.Raw) }
func (v Value) String() string         { return string(v.Raw) }

func (v Value) Clone() Value {
	return Value{Raw: append(json.RawMessage(nil), v.Raw...)}
}

func (v Value) MarshalJSON() ([]byte, error) {
	if len(v.Raw) == 0 {
		return []byte("null"), nil
	}
	return v.Raw, nil
}

func (v *Value) UnmarshalJSON(data []byte) error {
	value, err := NewValue(data)
	if err != nil {
		return err
	}
	*v = value
	return nil
}

func canonicalJSON(value any) ([]byte, error) {
	switch typed := value.(type) {
	case map[string]any:
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		var b strings.Builder
		b.WriteByte('{')
		for idx, key := range keys {
			if idx > 0 {
				b.WriteByte(',')
			}
			kb, _ := json.Marshal(key)
			vb, err := canonicalJSON(typed[key])
			if err != nil {
				return nil, err
			}
			b.Write(kb)
			b.WriteByte(':')
			b.Write(vb)
		}
		b.WriteByte('}')
		return []byte(b.String()), nil
	case []any:
		parts := make([]json.RawMessage, len(typed))
		for idx, item := range typed {
			encoded, err := canonicalJSON(item)
			if err != nil {
				return nil, err
			}
			parts[idx] = encoded
		}
		return json.Marshal(parts)
	default:
		return json.Marshal(typed)
	}
}

type Row struct {
	ID          string            `json:"id"`
	Key         string            `json:"key"`
	Valid       Interval          `json:"valid"`
	Recorded    Interval          `json:"recorded"`
	Value       Value             `json:"value"`
	Tombstone   bool              `json:"tombstone,omitempty"`
	Sequence    uint64            `json:"sequence"`
	Transaction string            `json:"transaction"`
	RequestID   string            `json:"request_id"`
	Reason      string            `json:"reason,omitempty"`
	Parents     []string          `json:"parents,omitempty"`
	Attributes  map[string]string `json:"attributes,omitempty"`
	// BranchSource records which participant of a three-way merge supplied the
	// segment represented by this row. Ordinary corrections leave it empty.
	BranchSource *BranchSource `json:"branch_source,omitempty"`
}

// BranchSource explains which branch a merged row segment came from.
type BranchSource struct {
	Side MergeSide `json:"side"`
	Name string    `json:"name"`
}

// MergeSide names a participant in a three-way merge.
type MergeSide string

const (
	MergeSideBase  MergeSide = "base"
	MergeSideLeft  MergeSide = "left"
	MergeSideRight MergeSide = "right"
	MergeSideBoth  MergeSide = "both"
)

func (s MergeSide) Valid() bool {
	switch s {
	case MergeSideBase, MergeSideLeft, MergeSideRight, MergeSideBoth:
		return true
	default:
		return false
	}
}

func (r Row) Validate() error {
	if r.ID == "" || r.Key == "" {
		return fmt.Errorf("row id and key are required")
	}
	if err := r.Valid.Validate(); err != nil {
		return fmt.Errorf("row %s valid interval: %w", r.ID, err)
	}
	if err := r.Recorded.Validate(); err != nil {
		return fmt.Errorf("row %s recorded interval: %w", r.ID, err)
	}
	if r.Transaction == "" || r.RequestID == "" {
		return fmt.Errorf("row %s transaction and request identity are required", r.ID)
	}
	return nil
}

func (r Row) Visible(validAt, recordedAt int64) bool {
	return r.Valid.Contains(validAt) && r.Recorded.Contains(recordedAt)
}

func (r Row) Current() bool { return r.Recorded.To.Infinite }

func (r Row) Clone() Row {
	out := r
	out.Parents = append([]string(nil), r.Parents...)
	if r.Attributes != nil {
		out.Attributes = make(map[string]string, len(r.Attributes))
		for key, value := range r.Attributes {
			out.Attributes[key] = value
		}
	}
	if r.BranchSource != nil {
		source := *r.BranchSource
		out.BranchSource = &source
	}
	out.Value.Raw = append(json.RawMessage(nil), r.Value.Raw...)
	return out
}

func StableRowID(key string, valid Interval, recordedFrom int64, sequence uint64, ordinal int) string {
	payload := fmt.Sprintf("%s\x00%d\x00%s\x00%d\x00%d\x00%d", key, valid.From, valid.To.String(), recordedFrom, sequence, ordinal)
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:12])
}

func SortRows(rows []Row) {
	sort.SliceStable(rows, func(i, j int) bool {
		left, right := rows[i], rows[j]
		if left.Key != right.Key {
			return left.Key < right.Key
		}
		if left.Valid.From != right.Valid.From {
			return left.Valid.From < right.Valid.From
		}
		if cmp := left.Valid.To.Compare(right.Valid.To); cmp != 0 {
			return cmp < 0
		}
		if left.Recorded.From != right.Recorded.From {
			return left.Recorded.From < right.Recorded.From
		}
		if left.Sequence != right.Sequence {
			return left.Sequence < right.Sequence
		}
		return left.ID < right.ID
	})
}

func CloneRows(rows []Row) []Row {
	out := make([]Row, len(rows))
	for idx := range rows {
		out[idx] = rows[idx].Clone()
	}
	return out
}
