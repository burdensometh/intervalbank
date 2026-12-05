package index

import (
	"fmt"
	"sort"

	"intervalbank/temporal"
)

type KeyStats struct {
	Key                string         `json:"key"`
	Rows               int            `json:"rows"`
	CurrentRows        int            `json:"current_rows"`
	HistoricalRows     int            `json:"historical_rows"`
	EarliestValid      int64          `json:"earliest_valid"`
	LatestValid        temporal.Bound `json:"latest_valid"`
	EarliestRecorded   int64          `json:"earliest_recorded"`
	LatestRecordedFrom int64          `json:"latest_recorded_from"`
	MaxSequence        uint64         `json:"max_sequence"`
}

func (idx *Index) Stats(rows []temporal.Row) ([]KeyStats, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(rows) != idx.rowCount {
		return nil, fmt.Errorf("stats rows differ from index generation")
	}
	keys := make([]string, 0, len(idx.byKey))
	for key := range idx.byKey {
		keys = append(keys, key)
	}
	temporal.SortCanonicalKeys(keys)
	out := make([]KeyStats, 0, len(keys))
	for _, key := range keys {
		entries := idx.byKey[key].Entries
		stats := KeyStats{Key: key, Rows: len(entries)}
		for position, entry := range entries {
			if position == 0 || entry.Valid.From < stats.EarliestValid {
				stats.EarliestValid = entry.Valid.From
			}
			if position == 0 || entry.Valid.To.Compare(stats.LatestValid) > 0 {
				stats.LatestValid = entry.Valid.To
			}
			if position == 0 || entry.Recorded.From < stats.EarliestRecorded {
				stats.EarliestRecorded = entry.Recorded.From
			}
			if entry.Recorded.From > stats.LatestRecordedFrom {
				stats.LatestRecordedFrom = entry.Recorded.From
			}
			if entry.Sequence > stats.MaxSequence {
				stats.MaxSequence = entry.Sequence
			}
			if entry.Recorded.To.Infinite {
				stats.CurrentRows++
			} else {
				stats.HistoricalRows++
			}
		}
		out = append(out, stats)
	}
	return out, nil
}

// HistoryCandidates selects every version for a key in deterministic order.
// It is separate from point lookup because history must not accidentally
// inherit recorded-time pruning.
func (idx *Index) HistoryCandidates(key string) []int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	keyIndex, ok := idx.byKey[key]
	if !ok {
		return nil
	}
	out := make([]int, len(keyIndex.Entries))
	for position, entry := range keyIndex.Entries {
		out[position] = entry.RowIndex
	}
	return out
}

// ConflictSummary reports current rows that overlap an intended valid range.
// The caller can bind the summary to IndexVersion and reject a plan if the
// generation changes before commit.
type ConflictSummary struct {
	IndexVersion uint64   `json:"index_version"`
	Key          string   `json:"key"`
	RowIDs       []string `json:"row_ids"`
	MaxSequence  uint64   `json:"max_sequence"`
}

func (idx *Index) Conflicts(rows []temporal.Row, key string, valid temporal.Interval) (ConflictSummary, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(rows) != idx.rowCount {
		return ConflictSummary{}, fmt.Errorf("rows do not match index generation")
	}
	summary := ConflictSummary{IndexVersion: idx.version, Key: key}
	keyIndex := idx.byKey[key]
	for _, entry := range keyIndex.Entries {
		if !entry.Recorded.To.Infinite || !entry.Valid.Overlaps(valid) {
			continue
		}
		row := rows[entry.RowIndex]
		summary.RowIDs = append(summary.RowIDs, row.ID)
		if row.Sequence > summary.MaxSequence {
			summary.MaxSequence = row.Sequence
		}
	}
	sort.Strings(summary.RowIDs)
	return summary, nil
}

type LookupCost struct {
	TotalForKey int `json:"total_for_key"`
	BeforeStart int `json:"before_start"`
	Candidates  int `json:"candidates"`
}

func (idx *Index) ExplainPointCost(key string, validAt, recordedAt int64) LookupCost {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	keyIndex := idx.byKey[key]
	limit := sort.Search(len(keyIndex.Entries), func(i int) bool { return keyIndex.Entries[i].Valid.From > validAt })
	candidates := 0
	for position := limit - 1; position >= 0; position-- {
		prefix := keyIndex.PrefixMaxValidTo[position]
		if !prefix.Infinite && prefix.Value <= validAt {
			break
		}
		entry := keyIndex.Entries[position]
		if entry.Valid.Contains(validAt) && entry.Recorded.Contains(recordedAt) {
			candidates++
		}
	}
	return LookupCost{TotalForKey: len(keyIndex.Entries), BeforeStart: limit, Candidates: candidates}
}
