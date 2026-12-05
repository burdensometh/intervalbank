package tx

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
)

type FrameStatus struct {
	Sequence       uint64         `json:"sequence"`
	Transaction    string         `json:"transaction"`
	Operation      FrameOperation `json:"operation,omitempty"`
	PreparePresent bool           `json:"prepare_present"`
	CommitPresent  bool           `json:"commit_present"`
	HashMatches    bool           `json:"hash_matches"`
	RowCount       int            `json:"row_count,omitempty"`
	RequestID      string         `json:"request_id,omitempty"`
	AuditRoot      string         `json:"audit_root,omitempty"`
}

type JournalReport struct {
	Path             string        `json:"path"`
	Lines            int           `json:"lines"`
	ValidLines       int           `json:"valid_lines"`
	TornFinalLine    bool          `json:"torn_final_line"`
	PreparedFrames   int           `json:"prepared_frames"`
	CommittedFrames  int           `json:"committed_frames"`
	Uncommitted      int           `json:"uncommitted"`
	LastCommittedSeq uint64        `json:"last_committed_sequence"`
	Frames           []FrameStatus `json:"frames"`
}

func (db *Database) InspectJournal() (JournalReport, error) {
	db.mu.RLock()
	path := db.journal.path
	db.mu.RUnlock()
	file, err := os.Open(path)
	if err != nil {
		return JournalReport{}, err
	}
	defer file.Close()
	report := JournalReport{Path: path}
	type pair struct {
		prepare *journalLine
		commit  *journalLine
	}
	frames := make(map[string]*pair)
	reader := bufio.NewReader(file)
	for {
		data, readErr := reader.ReadBytes('\n')
		if len(data) > 0 {
			report.Lines++
			trimmed := bytes.TrimSpace(data)
			if len(trimmed) > 0 {
				var line journalLine
				if err := json.Unmarshal(trimmed, &line); err != nil {
					if readErr == io.EOF {
						report.TornFinalLine = true
						break
					}
					return JournalReport{}, fmt.Errorf("journal line %d: %w", report.Lines, err)
				}
				report.ValidLines++
				key := fmt.Sprintf("%020d/%s", line.Sequence, line.Transaction)
				entry := frames[key]
				if entry == nil {
					entry = &pair{}
					frames[key] = entry
				}
				if line.Kind == "prepare" {
					copy := line
					entry.prepare = &copy
				} else if line.Kind == "commit" {
					copy := line
					entry.commit = &copy
				}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return JournalReport{}, readErr
		}
	}
	keys := make([]string, 0, len(frames))
	for key := range frames {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		pair := frames[key]
		status := FrameStatus{}
		if pair.prepare != nil {
			report.PreparedFrames++
			status.PreparePresent = true
			status.Sequence = pair.prepare.Sequence
			status.Transaction = pair.prepare.Transaction
			status.Operation = pair.prepare.Operation
			if status.Operation == "" {
				status.Operation = FrameCommit
			}
			if pair.prepare.State != nil {
				status.RowCount = len(pair.prepare.State.Rows)
				status.AuditRoot = pair.prepare.State.Ledger.Root()
			}
			if pair.prepare.Result != nil {
				status.RequestID = pair.prepare.Result.RequestID
			}
		}
		if pair.commit != nil {
			status.CommitPresent = true
			if status.Transaction == "" {
				status.Sequence = pair.commit.Sequence
				status.Transaction = pair.commit.Transaction
				status.Operation = pair.commit.Operation
				if status.Operation == "" {
					status.Operation = FrameCommit
				}
			}
		}
		status.HashMatches = pair.prepare != nil && pair.commit != nil && pair.prepare.PrepareHash == pair.commit.PrepareHash
		if status.HashMatches {
			report.CommittedFrames++
			if status.Sequence > report.LastCommittedSeq {
				report.LastCommittedSeq = status.Sequence
			}
		} else if status.PreparePresent {
			report.Uncommitted++
		}
		report.Frames = append(report.Frames, status)
	}
	return report, nil
}
