package tx

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"

	"intervalbank/temporal"
	"intervalbank/write"
)

const LegacyJournalV1 = "intervalbank-journal-v1"

// LegacyJournalCorrection is the historical command shape. The valid end was
// inclusive, MaxInt64 meant infinity, and a record contained no transaction
// digest or audit root.
type LegacyJournalCorrection struct {
	Key          string            `json:"key"`
	ValidFrom    int64             `json:"valid_from"`
	ValidThrough int64             `json:"valid_through"`
	Value        json.RawMessage   `json:"value"`
	Deleted      bool              `json:"deleted,omitempty"`
	Reason       string            `json:"reason,omitempty"`
	Attributes   map[string]string `json:"attributes,omitempty"`
}

type LegacyJournalRecord struct {
	Format      string                    `json:"format"`
	Sequence    uint64                    `json:"sequence"`
	RequestID   string                    `json:"request_id"`
	RecordedAt  int64                     `json:"recorded_at"`
	Corrections []LegacyJournalCorrection `json:"corrections"`
}

func EncodeLegacyJournalV1(w io.Writer, records []LegacyJournalRecord) error {
	encoder := json.NewEncoder(w)
	for idx, record := range records {
		if record.Format == "" {
			record.Format = LegacyJournalV1
		}
		if err := validateLegacyJournalRecord(record, uint64(idx+1)); err != nil {
			return fmt.Errorf("legacy journal record %d: %w", idx, err)
		}
		if err := encoder.Encode(record); err != nil {
			return err
		}
	}
	return nil
}

func DecodeLegacyJournalV1(r io.Reader) ([]GroupRequest, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	var requests []GroupRequest
	line := 0
	var previousRecorded int64
	for scanner.Scan() {
		line++
		var record LegacyJournalRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return nil, fmt.Errorf("legacy journal line %d: %w", line, err)
		}
		if err := validateLegacyJournalRecord(record, uint64(line)); err != nil {
			return nil, fmt.Errorf("legacy journal line %d: %w", line, err)
		}
		if line > 1 && record.RecordedAt <= previousRecorded {
			return nil, fmt.Errorf("legacy journal line %d record time %d does not follow %d", line, record.RecordedAt, previousRecorded)
		}
		previousRecorded = record.RecordedAt
		request := GroupRequest{RequestID: record.RequestID, RecordedAt: record.RecordedAt}
		for correctionIndex, old := range record.Corrections {
			value, err := temporal.NewValue(old.Value)
			if err != nil {
				return nil, fmt.Errorf("legacy journal line %d correction %d: %w", line, correctionIndex, err)
			}
			valid, err := temporal.NewInterval(old.ValidFrom, temporal.InclusiveEndToExclusive(old.ValidThrough))
			if err != nil {
				return nil, fmt.Errorf("legacy journal line %d correction %d: %w", line, correctionIndex, err)
			}
			request.Corrections = append(request.Corrections, write.Correction{
				// Legacy journal keys are raw old-model strings; upgrade them
				// with the legacy rule so a literal "b64:" prefix is not
				// reinterpreted as the binary wire encoding.
				Key: temporal.LegacyCanonicalKey(old.Key), Valid: valid, Value: value, Tombstone: old.Deleted,
				Reason: old.Reason, Attributes: cloneLegacyAttributes(old.Attributes),
			})
		}
		requests = append(requests, request)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return requests, nil
}

func ReplayLegacyJournalV1(r io.Reader, db *Database) ([]Result, error) {
	requests, err := DecodeLegacyJournalV1(r)
	if err != nil {
		return nil, err
	}
	state := db.DurableState()
	if state.Sequence != 0 || len(state.Rows) != 0 {
		return nil, fmt.Errorf("legacy journal replay requires an empty database")
	}
	results := make([]Result, 0, len(requests))
	for idx, request := range requests {
		result, err := db.Commit(request)
		if err != nil {
			return results, fmt.Errorf("replay legacy request %d %q: %w", idx+1, request.RequestID, err)
		}
		results = append(results, result)
	}
	return results, nil
}

func validateLegacyJournalRecord(record LegacyJournalRecord, expectedSequence uint64) error {
	if record.Format != LegacyJournalV1 {
		return fmt.Errorf("format %q is not %s", record.Format, LegacyJournalV1)
	}
	if record.Sequence != expectedSequence {
		return fmt.Errorf("sequence %d, expected %d", record.Sequence, expectedSequence)
	}
	if record.RequestID == "" || len(record.Corrections) == 0 {
		return fmt.Errorf("request identity and corrections are required")
	}
	keys := make(map[string]struct{}, len(record.Corrections))
	for idx, correction := range record.Corrections {
		if correction.Key == "" {
			return fmt.Errorf("correction %d has empty key", idx)
		}
		if _, exists := keys[correction.Key]; exists {
			return fmt.Errorf("correction %d repeats key %q", idx, correction.Key)
		}
		keys[correction.Key] = struct{}{}
		if correction.ValidThrough != math.MaxInt64 && correction.ValidThrough < correction.ValidFrom {
			return fmt.Errorf("correction %d has reversed inclusive interval", idx)
		}
		if _, err := temporal.NewValue(correction.Value); err != nil {
			return fmt.Errorf("correction %d: %w", idx, err)
		}
	}
	return nil
}

func cloneLegacyAttributes(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make(map[string]string, len(values))
	for _, key := range keys {
		out[key] = values[key]
	}
	return out
}
