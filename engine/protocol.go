package engine

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"intervalbank/tx"
	"intervalbank/write"
)

type WireCorrection struct {
	Key        string            `json:"key"`
	ValidFrom  int64             `json:"valid_from"`
	ValidTo    *int64            `json:"valid_to,omitempty"`
	Value      json.RawMessage   `json:"value"`
	Tombstone  bool              `json:"tombstone,omitempty"`
	Reason     string            `json:"reason,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

type Command struct {
	Op            string           `json:"op"`
	RequestID     string           `json:"request_id,omitempty"`
	RecordedAt    int64            `json:"recorded_at,omitempty"`
	ExpectedSeq   *uint64          `json:"expected_sequence,omitempty"`
	Fault         tx.FaultPoint    `json:"fault,omitempty"`
	Corrections   []WireCorrection `json:"corrections,omitempty"`
	Key           string           `json:"key,omitempty"`
	ValidAt       int64            `json:"valid_at,omitempty"`
	ValidFrom     int64            `json:"valid_from,omitempty"`
	ValidTo       *int64           `json:"valid_to,omitempty"`
	LeftRecorded  int64            `json:"left_recorded_at,omitempty"`
	RightRecorded int64            `json:"right_recorded_at,omitempty"`
	RowID         string           `json:"row_id,omitempty"`
	Path          string           `json:"path,omitempty"`
	Workload      WorkloadConfig   `json:"workload,omitempty"`

	// load_v1 backfill options. The primary names are conflict_policy,
	// key_policies, import_id, batch_size; the aliases accept the same
	// caller vocabulary and are normalized in LoadV1OptionsFromCommand.
	Conflict        string            `json:"conflict,omitempty"`
	ConflictPolicy  string            `json:"conflict_policy,omitempty"`
	OnConflict      string            `json:"on_conflict,omitempty"`
	ConflictMode    string            `json:"conflict_mode,omitempty"`
	KeyPolicies     map[string]string `json:"key_policies,omitempty"`
	PerKeyPolicies  map[string]string `json:"per_key_policies,omitempty"`
	KeyPolicy       map[string]string `json:"key_policy,omitempty"`
	PerKey          map[string]string `json:"per_key,omitempty"`
	ImportID        string            `json:"import_id,omitempty"`
	JobID           string            `json:"job_id,omitempty"`
	BatchSize       int               `json:"batch_size,omitempty"`
	ChunkSize       int               `json:"chunk_size,omitempty"`
	BatchRows       int               `json:"batch_rows,omitempty"`
	FaultBatch      int               `json:"fault_batch,omitempty"`
	FaultAfterBatch int               `json:"fault_after_batch,omitempty"`
	MaxBatches      int               `json:"max_batches,omitempty"`
}

type Response struct {
	OK     bool   `json:"ok"`
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

func (e *Engine) Execute(command Command) (any, error) {
	switch strings.ToLower(command.Op) {
	case "correct", "seed":
		corrections := make([]write.Correction, 0, len(command.Corrections))
		for idx, wire := range command.Corrections {
			correction, err := MakeCorrection(wire.Key, wire.ValidFrom, wire.ValidTo, wire.Value, wire.Tombstone, wire.Reason, wire.Attributes)
			if err != nil {
				return nil, fmt.Errorf("correction %d: %w", idx, err)
			}
			corrections = append(corrections, correction)
		}
		request := tx.GroupRequest{RequestID: command.RequestID, RecordedAt: command.RecordedAt, ExpectedSeq: command.ExpectedSeq, Fault: command.Fault, Corrections: corrections}
		return e.Correct(request)
	case "query":
		return e.Query(command.Key, command.ValidAt, command.RecordedAt)
	case "query_reference":
		return e.QueryReference(command.Key, command.ValidAt, command.RecordedAt)
	case "range":
		interval, err := ParseInterval(command.ValidFrom, command.ValidTo)
		if err != nil {
			return nil, err
		}
		return e.Range(command.Key, interval, command.RecordedAt)
	case "diff":
		return e.Compare(command.Key, command.ValidAt, command.LeftRecorded, command.RightRecorded)
	case "history":
		return e.History(command.Key), nil
	case "changes":
		return e.Changes(command.Key), nil
	case "timeline":
		return e.Timeline(command.Key, command.RecordedAt)
	case "recorded_timeline":
		return e.RecordedTimeline(command.Key, command.ValidAt)
	case "diff_range":
		interval, err := ParseInterval(command.ValidFrom, command.ValidTo)
		if err != nil {
			return nil, err
		}
		return e.CompareRange(command.Key, interval, command.LeftRecorded, command.RightRecorded)
	case "explain":
		return e.Explain(command.RowID)
	case "proof":
		return e.Proof(command.RowID)
	case "verify":
		return e.Verify(), nil
	case "checkpoint":
		return e.Checkpoint()
	case "reopen":
		if err := e.Reopen(); err != nil {
			return nil, err
		}
		return e.Stats(), nil
	case "load_v1":
		if err := RequireFile(command.Path); err != nil {
			return nil, err
		}
		options := LoadV1OptionsFromCommand(command)
		// The bare original command shape on an empty bank (or a replay of a
		// request already installed by the sequence-one legacy path) keeps
		// returning the historical tx.Result receipt exactly. Running banks
		// and any new backfill options take the resumable BackfillReport.
		if options.PlainLegacyShape() {
			state := e.database.DurableState()
			_, requestKnown := state.Requests[options.RequestID]
			if (state.Sequence == 0 && len(state.Rows) == 0) || requestKnown {
				return e.LoadLegacyV1(command.Path, command.RequestID)
			}
		}
		return e.LoadV1(options)
	case "export":
		return e.Export(command.Path)
	case "journal":
		return e.Journal()
	case "validate_state":
		return e.ValidateState(), nil
	case "workload":
		return RunRepresentativeWorkload(command.Workload)
	case "stats":
		return e.Stats(), nil
	case "catalog":
		return Catalog(), nil
	case "health":
		return e.Health(), nil
	default:
		return nil, fmt.Errorf("unknown operation %q", command.Op)
	}
}

func Serve(e *Engine, input io.Reader, output io.Writer) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64*1024), 8*1024*1024)
	encoder := json.NewEncoder(output)
	line := 0
	for scanner.Scan() {
		line++
		text := strings.TrimSpace(scanner.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		var command Command
		if err := json.Unmarshal([]byte(text), &command); err != nil {
			if encodeErr := encoder.Encode(Response{OK: false, Error: fmt.Sprintf("line %d: %v", line, err)}); encodeErr != nil {
				return encodeErr
			}
			continue
		}
		result, err := e.Execute(command)
		response := Response{OK: err == nil, Result: result}
		if err != nil {
			response.Error = err.Error()
			response.Result = nil
		}
		if err := encoder.Encode(response); err != nil {
			return err
		}
	}
	return scanner.Err()
}
