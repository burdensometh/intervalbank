package tx

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"intervalbank/audit"
)

const journalFormat = "intervalbank-journal-v2"

// FrameOperation distinguishes correction commits from deferred-registry
// mutations. Registry frames keep the ledger sequence of their surrounding
// state but still move the durable deferred registry through prepare/commit.
type FrameOperation string

const (
	FrameCommit   FrameOperation = "commit"
	FrameRegister FrameOperation = "register"
	FrameCancel   FrameOperation = "cancel"
	FrameBlock    FrameOperation = "block"
)

type journalLine struct {
	Format      string         `json:"format"`
	Kind        string         `json:"kind"`
	Operation   FrameOperation `json:"operation,omitempty"`
	Transaction string         `json:"transaction"`
	Sequence    uint64         `json:"sequence"`
	FrameNonce  uint64         `json:"frame_nonce,omitempty"`
	PrepareHash string         `json:"prepare_hash"`
	State       *DurableState  `json:"state,omitempty"`
	Result      *Result        `json:"result,omitempty"`
}

type journal struct {
	path string
}

func openJournal(directory string) (*journal, error) {
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(directory, "journal.jsonl")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}
	return &journal{path: path}, nil
}

func (j *journal) appendPrepare(operation FrameOperation, transaction string, sequence uint64, state DurableState, result Result) (string, error) {
	line := journalLine{Format: journalFormat, Kind: "prepare", Operation: operation, Transaction: transaction, Sequence: sequence, FrameNonce: state.FrameNonce, State: &state, Result: &result}
	hash, err := prepareHash(line)
	if err != nil {
		return "", err
	}
	line.PrepareHash = hash
	return hash, j.append(line)
}

func (j *journal) appendCommit(operation FrameOperation, transaction string, sequence uint64, hash string) error {
	return j.append(journalLine{Format: journalFormat, Kind: "commit", Operation: operation, Transaction: transaction, Sequence: sequence, PrepareHash: hash})
}

func (j *journal) append(line journalLine) error {
	encoded, err := json.Marshal(line)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(j.path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := file.Write(append(encoded, '\n')); err != nil {
		return err
	}
	return file.Sync()
}

func (j *journal) recover(afterNonce uint64) ([]journalLine, error) {
	file, err := os.Open(j.path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	type frame struct {
		order      int
		prepare    journalLine
		commit     *journalLine
		hasPrepare bool
		hasCommit  bool
	}
	framesByKey := make(map[string]*frame)
	reader := bufio.NewReader(file)
	lineNumber := 0
	order := 0
	for {
		data, readErr := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(data)) > 0 {
			lineNumber++
			var line journalLine
			if err := json.Unmarshal(bytes.TrimSpace(data), &line); err != nil {
				if readErr == io.EOF {
					break // a torn final append is not durable
				}
				return nil, fmt.Errorf("journal line %d: %w", lineNumber, err)
			}
			if line.Format != journalFormat {
				return nil, fmt.Errorf("journal line %d has format %q", lineNumber, line.Format)
			}
			key := journalKey(line.Sequence, line.Transaction)
			entry := framesByKey[key]
			if entry == nil {
				entry = &frame{}
				framesByKey[key] = entry
			}
			switch line.Kind {
			case "prepare":
				expected, err := prepareHash(line)
				if err != nil {
					return nil, err
				}
				if expected != line.PrepareHash || line.State == nil || line.Result == nil {
					return nil, fmt.Errorf("journal line %d has invalid prepare", lineNumber)
				}
				entry.prepare = line
				entry.hasPrepare = true
			case "commit":
				order++
				commit := line
				entry.commit = &commit
				entry.hasCommit = true
				entry.order = order
			default:
				return nil, fmt.Errorf("journal line %d has kind %q", lineNumber, line.Kind)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	ordered := make([]frame, 0, len(framesByKey))
	for _, entry := range framesByKey {
		if !entry.hasPrepare || !entry.hasCommit {
			continue // an uncommitted prepare is not durable
		}
		if entry.prepare.PrepareHash != entry.commit.PrepareHash {
			continue
		}
		// Frames already captured by the checkpoint are identified by the
		// monotonic frame nonce, which also advances for registry-only frames
		// that keep the ledger sequence unchanged.
		if entry.prepare.FrameNonce <= afterNonce {
			continue
		}
		ordered = append(ordered, *entry)
	}
	sort.Slice(ordered, func(i, k int) bool {
		if ordered[i].order != ordered[k].order {
			return ordered[i].order < ordered[k].order
		}
		return ordered[i].prepare.Sequence < ordered[k].prepare.Sequence
	})
	out := make([]journalLine, 0, len(ordered))
	for _, entry := range ordered {
		out = append(out, entry.prepare)
	}
	return out, nil
}

func journalKey(sequence uint64, transaction string) string {
	return fmt.Sprintf("%020d/%s", sequence, transaction)
}

func prepareHash(line journalLine) (string, error) {
	line.PrepareHash = ""
	return audit.RequestDigest(line)
}
