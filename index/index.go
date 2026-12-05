package index

import (
	"fmt"
	"sort"
	"sync"

	"intervalbank/temporal"
)

type Entry struct {
	RowIndex  int               `json:"row_index"`
	Valid     temporal.Interval `json:"valid"`
	Recorded  temporal.Interval `json:"recorded"`
	Sequence  uint64            `json:"sequence"`
	Tombstone bool              `json:"tombstone"`
}

type KeyIndex struct {
	Entries          []Entry          `json:"entries"`
	PrefixMaxValidTo []temporal.Bound `json:"prefix_max_valid_to"`
}

type Index struct {
	mu       sync.RWMutex
	byKey    map[string]KeyIndex
	rowCount int
	version  uint64
}

func Build(rows []temporal.Row, version uint64) (*Index, error) {
	idx := &Index{}
	if err := idx.Rebuild(rows, version); err != nil {
		return nil, err
	}
	return idx, nil
}

func (idx *Index) Rebuild(rows []temporal.Row, version uint64) error {
	byKey := make(map[string]KeyIndex)
	for rowIndex, row := range rows {
		if err := row.Validate(); err != nil {
			return err
		}
		key := byKey[row.Key]
		key.Entries = append(key.Entries, Entry{
			RowIndex: rowIndex, Valid: row.Valid, Recorded: row.Recorded,
			Sequence: row.Sequence, Tombstone: row.Tombstone,
		})
		byKey[row.Key] = key
	}
	for name, key := range byKey {
		sort.SliceStable(key.Entries, func(i, j int) bool {
			left, right := key.Entries[i], key.Entries[j]
			if left.Valid.From != right.Valid.From {
				return left.Valid.From < right.Valid.From
			}
			if cmp := left.Valid.To.Compare(right.Valid.To); cmp != 0 {
				return cmp < 0
			}
			if left.Recorded.From != right.Recorded.From {
				return left.Recorded.From < right.Recorded.From
			}
			return left.RowIndex < right.RowIndex
		})
		key.PrefixMaxValidTo = make([]temporal.Bound, len(key.Entries))
		var maximum temporal.Bound
		for position, entry := range key.Entries {
			if position == 0 || entry.Valid.To.Compare(maximum) > 0 {
				maximum = entry.Valid.To
			}
			key.PrefixMaxValidTo[position] = maximum
		}
		byKey[name] = key
	}
	idx.mu.Lock()
	idx.byKey = byKey
	idx.rowCount = len(rows)
	idx.version = version
	idx.mu.Unlock()
	return nil
}

func (idx *Index) Version() uint64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.version
}

func (idx *Index) RowCount() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.rowCount
}

// PointCandidates returns row indexes whose two intervals contain the points.
// Prefix maxima allow nested valid intervals without stopping at the first
// earlier start whose own end is too small.
func (idx *Index) PointCandidates(key string, validAt, recordedAt int64) []int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	keyIndex, ok := idx.byKey[key]
	if !ok {
		return nil
	}
	limit := sort.Search(len(keyIndex.Entries), func(i int) bool {
		return keyIndex.Entries[i].Valid.From > validAt
	})
	var out []int
	for position := limit - 1; position >= 0; position-- {
		prefix := keyIndex.PrefixMaxValidTo[position]
		if !prefix.Infinite && prefix.Value <= validAt {
			break
		}
		entry := keyIndex.Entries[position]
		if entry.Valid.Contains(validAt) && entry.Recorded.Contains(recordedAt) {
			out = append(out, entry.RowIndex)
		}
	}
	sort.Ints(out)
	return out
}

func (idx *Index) RangeCandidates(key string, valid temporal.Interval, recordedAt int64) []int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	keyIndex, ok := idx.byKey[key]
	if !ok {
		return nil
	}
	limit := len(keyIndex.Entries)
	if !valid.To.Infinite {
		limit = sort.Search(len(keyIndex.Entries), func(i int) bool {
			return keyIndex.Entries[i].Valid.From >= valid.To.Value
		})
	}
	var out []int
	for position := 0; position < limit; position++ {
		entry := keyIndex.Entries[position]
		if entry.Valid.Overlaps(valid) && entry.Recorded.Contains(recordedAt) {
			out = append(out, entry.RowIndex)
		}
	}
	return out
}

func (idx *Index) CurrentOverlapCandidates(key string, valid temporal.Interval) []int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	keyIndex, ok := idx.byKey[key]
	if !ok {
		return nil
	}
	var out []int
	for _, entry := range keyIndex.Entries {
		if entry.Recorded.To.Infinite && entry.Valid.Overlaps(valid) {
			out = append(out, entry.RowIndex)
		}
	}
	return out
}

// CurrentRows clones every current version for key. The row slice must be
// the same generation as the index. It is the complete candidate set required
// to plan a correction for key; unlike CurrentOverlapCandidates it does not
// prune by a target valid interval, because planning also needs non-overlapping
// neighbours and the unchanged projection. Cost is proportional to that key's
// version count rather than the full row collection.
func (idx *Index) CurrentRows(rows []temporal.Row, key string) ([]temporal.Row, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(rows) != idx.rowCount {
		return nil, fmt.Errorf("rows do not match index generation")
	}
	keyIndex, ok := idx.byKey[key]
	if !ok {
		return nil, nil
	}
	var out []temporal.Row
	for _, entry := range keyIndex.Entries {
		if !entry.Recorded.To.Infinite {
			continue
		}
		if entry.RowIndex < 0 || entry.RowIndex >= len(rows) {
			return nil, fmt.Errorf("key %q has out-of-range row index %d", key, entry.RowIndex)
		}
		row := rows[entry.RowIndex]
		if row.Key != key || row.Valid != entry.Valid || row.Recorded != entry.Recorded {
			return nil, fmt.Errorf("index entry for key %q does not match row %s", key, row.ID)
		}
		out = append(out, row.Clone())
	}
	return out, nil
}

func (idx *Index) ValidateAgainst(rows []temporal.Row) error {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.rowCount != len(rows) {
		return fmt.Errorf("index has %d rows, state has %d", idx.rowCount, len(rows))
	}
	seen := make([]int, len(rows))
	for key, keyIndex := range idx.byKey {
		for _, entry := range keyIndex.Entries {
			if entry.RowIndex < 0 || entry.RowIndex >= len(rows) {
				return fmt.Errorf("key %q has out-of-range row index %d", key, entry.RowIndex)
			}
			row := rows[entry.RowIndex]
			if row.Key != key || row.Valid != entry.Valid || row.Recorded != entry.Recorded {
				return fmt.Errorf("index entry for key %q does not match row %s", key, row.ID)
			}
			seen[entry.RowIndex]++
		}
	}
	for rowIndex, count := range seen {
		if count != 1 {
			return fmt.Errorf("row %d is indexed %d times", rowIndex, count)
		}
	}
	return nil
}

func (idx *Index) Keys() []string {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	keys := make([]string, 0, len(idx.byKey))
	for key := range idx.byKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
