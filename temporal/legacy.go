package temporal

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
)

const LegacyV1 = "intervalbank-v1"

// LegacyRow is the real v1 disk shape. Both endpoints were inclusive and
// MaxInt64 represented an open end. V1 had no recorded-to field because every
// encoded row was current at the time of export.
type LegacyRow struct {
	Key          string            `json:"key"`
	ValidFrom    int64             `json:"valid_from"`
	ValidThrough int64             `json:"valid_through"`
	RecordedAt   int64             `json:"recorded_at"`
	Value        json.RawMessage   `json:"value"`
	Deleted      bool              `json:"deleted,omitempty"`
	Reason       string            `json:"reason,omitempty"`
	Attributes   map[string]string `json:"attributes,omitempty"`
}

type LegacyEnvelope struct {
	Format string      `json:"format"`
	Rows   []LegacyRow `json:"rows"`
}

func EncodeLegacyV1(w io.Writer, rows []LegacyRow) error {
	for idx, row := range rows {
		if row.Key == "" {
			return fmt.Errorf("legacy row %d has empty key", idx)
		}
		if row.ValidThrough != math.MaxInt64 && row.ValidThrough < row.ValidFrom {
			return fmt.Errorf("legacy row %d has reversed inclusive interval", idx)
		}
		if _, err := NewValue(row.Value); err != nil {
			return fmt.Errorf("legacy row %d: %w", idx, err)
		}
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(LegacyEnvelope{Format: LegacyV1, Rows: rows})
}

func DecodeLegacyV1(r io.Reader, requestID, transaction string, sequence uint64) ([]Row, error) {
	var envelope LegacyEnvelope
	decoder := json.NewDecoder(bufio.NewReader(r))
	if err := decoder.Decode(&envelope); err != nil {
		return nil, fmt.Errorf("decode legacy v1: %w", err)
	}
	if envelope.Format != LegacyV1 {
		return nil, fmt.Errorf("unsupported legacy format %q", envelope.Format)
	}
	rows := make([]Row, 0, len(envelope.Rows))
	for idx, old := range envelope.Rows {
		value, err := NewValue(old.Value)
		if err != nil {
			return nil, fmt.Errorf("legacy row %d: %w", idx, err)
		}
		valid, err := NewInterval(old.ValidFrom, InclusiveEndToExclusive(old.ValidThrough))
		if err != nil {
			return nil, fmt.Errorf("legacy row %d: %w", idx, err)
		}
		// v1 key strings are raw logical bytes (the v1 codec had no b64:
		// escaping). Canonicalize with the legacy rule so a v1 key that
		// literally starts with "b64:" keeps its identity instead of being
		// reinterpreted as a binary wire encoding.
		canonicalKey := LegacyCanonicalKey(old.Key)
		row := Row{
			ID:          StableRowID(canonicalKey, valid, old.RecordedAt, sequence, idx),
			Key:         canonicalKey,
			Valid:       valid,
			Recorded:    MustInterval(old.RecordedAt, Infinity()),
			Value:       value,
			Tombstone:   old.Deleted,
			Sequence:    sequence,
			Transaction: transaction,
			RequestID:   requestID,
			Reason:      old.Reason,
			Attributes:  cloneStrings(old.Attributes),
		}
		if err := row.Validate(); err != nil {
			return nil, fmt.Errorf("legacy row %d: %w", idx, err)
		}
		rows = append(rows, row)
	}
	SortRows(rows)
	return rows, nil
}

func cloneStrings(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}
