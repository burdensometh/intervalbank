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

const (
	// journalFormat is the current journal generation with canonical
	// binary-safe key encodings.
	journalFormat = "intervalbank-journal-v3"
	// journalFormatV2 is the pre-migration generation with raw key strings.
	journalFormatV2 = "intervalbank-journal-v2"
)

type journalLine struct {
	Format      string        `json:"format"`
	Kind        string        `json:"kind"`
	Transaction string        `json:"transaction"`
	Sequence    uint64        `json:"sequence"`
	PrepareHash string        `json:"prepare_hash"`
	State       *DurableState `json:"state,omitempty"`
	Result      *Result       `json:"result,omitempty"`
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

func (j *journal) appendPrepare(transaction string, sequence uint64, state DurableState, result Result) (string, error) {
	line := journalLine{Format: journalFormat, Kind: "prepare", Transaction: transaction, Sequence: sequence, State: &state, Result: &result}
	hash, err := prepareHash(line)
	if err != nil {
		return "", err
	}
	line.PrepareHash = hash
	return hash, j.append(line)
}

func (j *journal) appendCommit(transaction string, sequence uint64, hash string) error {
	return j.append(journalLine{Format: journalFormat, Kind: "commit", Transaction: transaction, Sequence: sequence, PrepareHash: hash})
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

func (j *journal) recover(afterSequence uint64) ([]journalLine, error) {
	file, err := os.Open(j.path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	prepares := make(map[string]journalLine)
	committed := make(map[string]journalLine)
	reader := bufio.NewReader(file)
	lineNumber := 0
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
			if line.Format != journalFormat && line.Format != journalFormatV2 {
				return nil, fmt.Errorf("journal line %d has format %q", lineNumber, line.Format)
			}
			key := fmt.Sprintf("%020d/%s", line.Sequence, line.Transaction)
			switch line.Kind {
			case "prepare":
				expected, err := prepareHash(line)
				if err != nil {
					return nil, err
				}
				if expected != line.PrepareHash || line.State == nil || line.Result == nil {
					return nil, fmt.Errorf("journal line %d has invalid prepare", lineNumber)
				}
				prepares[key] = line
			case "commit":
				committed[key] = line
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
	var out []journalLine
	for key, commit := range committed {
		prepare, ok := prepares[key]
		if !ok || prepare.PrepareHash != commit.PrepareHash || prepare.Sequence <= afterSequence {
			continue
		}
		out = append(out, prepare)
	}
	sort.Slice(out, func(i, k int) bool { return out[i].Sequence < out[k].Sequence })
	return out, nil
}

func prepareHash(line journalLine) (string, error) {
	line.PrepareHash = ""
	return audit.RequestDigest(line)
}
