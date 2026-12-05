package temporal

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
)

// StableLegacyRowID derives a content identity for a v1 row that is
// independent of the commit sequence the backfill happens to receive. Re-imports
// of the same legacy coordinates and value therefore resolve to the same row
// identity, which is what makes duplicate-file and resume handling safe.
func StableLegacyRowID(key string, valid Interval, recordedAt int64, value Value, ordinal int) string {
	payload := fmt.Sprintf("intervalbank-v1-backfill\x00%s\x00%d\x00%s\x00%d\x00%s\x00%d",
		key, valid.From, valid.To.String(), recordedAt, value.Raw, ordinal)
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:12])
}

// DecodeLegacyBackfill decodes a real v1 envelope for backfill into a bank
// that may already contain committed history.
//
// The original business-valid interval (v1 inclusive endpoints are converted
// to the engine's half-open [from,to)) and the original record time
// (LegacyRow.RecordedAt becomes Row.Recorded.From with an open recorded end,
// exactly as the v1 export modeled every row as current) are preserved
// verbatim. Unlike DecodeLegacyV1 the row identity is content-derived and the
// commit identity fields are left for the tx layer to stamp per batch.
func DecodeLegacyBackfill(r io.Reader, requestID string) ([]Row, error) {
	var envelope LegacyEnvelope
	decoder := json.NewDecoder(bufio.NewReader(r))
	if err := decoder.Decode(&envelope); err != nil {
		return nil, fmt.Errorf("decode legacy v1 backfill: %w", err)
	}
	if envelope.Format != LegacyV1 {
		return nil, fmt.Errorf("unsupported legacy format %q", envelope.Format)
	}
	rows := make([]Row, 0, len(envelope.Rows))
	seenIDs := make(map[string]struct{}, len(envelope.Rows))
	for idx, old := range envelope.Rows {
		if old.Key == "" {
			return nil, fmt.Errorf("legacy row %d has empty key", idx)
		}
		if old.ValidThrough != math.MaxInt64 && old.ValidThrough < old.ValidFrom {
			return nil, fmt.Errorf("legacy row %d has reversed inclusive interval", idx)
		}
		value, err := NewValue(old.Value)
		if err != nil {
			return nil, fmt.Errorf("legacy row %d: %w", idx, err)
		}
		valid, err := NewInterval(old.ValidFrom, InclusiveEndToExclusive(old.ValidThrough))
		if err != nil {
			return nil, fmt.Errorf("legacy row %d: %w", idx, err)
		}
		row := Row{
			ID:         StableLegacyRowID(old.Key, valid, old.RecordedAt, value, idx),
			Key:        old.Key,
			Valid:      valid,
			Recorded:   MustInterval(old.RecordedAt, Infinity()),
			Value:      value,
			Tombstone:  old.Deleted,
			Reason:     old.Reason,
			Attributes: cloneStrings(old.Attributes),
			// Template identity only; the backfill commit restamps Sequence,
			// Transaction and RequestID with the durable batch identity.
			RequestID: requestID,
		}
		if _, exists := seenIDs[row.ID]; exists {
			return nil, fmt.Errorf("legacy row %d duplicates content identity %s", idx, row.ID)
		}
		seenIDs[row.ID] = struct{}{}
		rows = append(rows, row)
	}
	SortRows(rows)
	return rows, nil
}
