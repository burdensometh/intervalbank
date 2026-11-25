package query

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"

	"intervalbank/temporal"
)

type HistoryCursor struct {
	Sequence     uint64 `json:"sequence"`
	Key          string `json:"key"`
	RecordedFrom int64  `json:"recorded_from"`
	ValidFrom    int64  `json:"valid_from"`
	RowID        string `json:"row_id"`
}

func (c HistoryCursor) Encode() (string, error) {
	if c.Key == "" || c.RowID == "" || c.Sequence == 0 {
		return "", fmt.Errorf("cursor identity is incomplete")
	}
	data, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func DecodeHistoryCursor(encoded string) (HistoryCursor, error) {
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return HistoryCursor{}, fmt.Errorf("decode history cursor: %w", err)
	}
	var cursor HistoryCursor
	if err := json.Unmarshal(data, &cursor); err != nil {
		return HistoryCursor{}, fmt.Errorf("decode history cursor payload: %w", err)
	}
	if cursor.Key == "" || cursor.RowID == "" || cursor.Sequence == 0 {
		return HistoryCursor{}, fmt.Errorf("history cursor is incomplete")
	}
	return cursor, nil
}

type HistoryPage struct {
	Sequence   uint64         `json:"sequence"`
	Key        string         `json:"key"`
	Rows       []temporal.Row `json:"rows"`
	NextCursor string         `json:"next_cursor,omitempty"`
	Complete   bool           `json:"complete"`
}

// PaginateHistory binds pagination to one immutable snapshot sequence. A
// cursor from another key or generation is rejected rather than silently
// skipping or duplicating rows after a concurrent commit.
func PaginateHistory(snapshot Snapshot, key string, limit int, encodedCursor string) (HistoryPage, error) {
	if key == "" {
		return HistoryPage{}, fmt.Errorf("history key is required")
	}
	if limit <= 0 || limit > 10000 {
		return HistoryPage{}, fmt.Errorf("history page limit must be 1..10000")
	}
	indexes := snapshot.Index.HistoryCandidates(key)
	rows := make([]temporal.Row, 0, len(indexes))
	for _, rowIndex := range indexes {
		if rowIndex < 0 || rowIndex >= len(snapshot.Rows) {
			return HistoryPage{}, fmt.Errorf("history row index %d is outside snapshot", rowIndex)
		}
		rows = append(rows, snapshot.Rows[rowIndex].Clone())
	}
	sort.SliceStable(rows, func(i, j int) bool { return historyLess(rows[i], rows[j]) })
	start := 0
	if encodedCursor != "" {
		cursor, err := DecodeHistoryCursor(encodedCursor)
		if err != nil {
			return HistoryPage{}, err
		}
		if cursor.Sequence != snapshot.Sequence || cursor.Key != key {
			return HistoryPage{}, fmt.Errorf("cursor belongs to sequence %d key %q, snapshot is %d key %q", cursor.Sequence, cursor.Key, snapshot.Sequence, key)
		}
		start = sort.Search(len(rows), func(i int) bool { return rowAfterCursor(rows[i], cursor) })
		if start == 0 || rows[start-1].ID != cursor.RowID {
			return HistoryPage{}, fmt.Errorf("cursor row %s is absent from snapshot", cursor.RowID)
		}
	}
	end := start + limit
	if end > len(rows) {
		end = len(rows)
	}
	page := HistoryPage{Sequence: snapshot.Sequence, Key: key, Rows: temporal.CloneRows(rows[start:end]), Complete: end == len(rows)}
	if !page.Complete && len(page.Rows) > 0 {
		last := page.Rows[len(page.Rows)-1]
		cursor := HistoryCursor{Sequence: snapshot.Sequence, Key: key, RecordedFrom: last.Recorded.From, ValidFrom: last.Valid.From, RowID: last.ID}
		encoded, err := cursor.Encode()
		if err != nil {
			return HistoryPage{}, err
		}
		page.NextCursor = encoded
	}
	return page, nil
}

func historyLess(left, right temporal.Row) bool {
	if left.Recorded.From != right.Recorded.From {
		return left.Recorded.From < right.Recorded.From
	}
	if left.Valid.From != right.Valid.From {
		return left.Valid.From < right.Valid.From
	}
	return left.ID < right.ID
}

func rowAfterCursor(row temporal.Row, cursor HistoryCursor) bool {
	if row.Recorded.From != cursor.RecordedFrom {
		return row.Recorded.From > cursor.RecordedFrom
	}
	if row.Valid.From != cursor.ValidFrom {
		return row.Valid.From > cursor.ValidFrom
	}
	return row.ID > cursor.RowID
}
