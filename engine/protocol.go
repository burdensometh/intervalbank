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
	Target        string           `json:"target,omitempty"`
	Workload      WorkloadConfig   `json:"workload,omitempty"`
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
		return e.LoadLegacyV1(command.Path, command.RequestID)
	case "export":
		return e.Export(command.Path)
	case "export_v2", "export-v2", "v2_export":
		if command.Path == "" {
			return nil, fmt.Errorf("export_v2 requires path (bundle directory)")
		}
		return e.ExportV2(command.Path)
	case "verify_v2", "verify_export_v2", "verify-v2":
		if command.Path == "" {
			return nil, fmt.Errorf("verify_v2 requires path (bundle directory)")
		}
		return e.VerifyExportV2(command.Path)
	case "migrate_v1_to_v2", "migrate_export_v1_to_v2", "migrate_v1_v2", "migrate-v1":
		if command.Path == "" || command.Target == "" {
			return nil, fmt.Errorf("migrate_v1_to_v2 requires path (v1 export file) and target (v2 bundle directory)")
		}
		if err := RequireFile(command.Path); err != nil {
			return nil, err
		}
		return e.MigrateExportV1ToV2(command.Path, command.Target)
	case "migrate_legacy_v1_to_v2", "migrate_legacy_v1", "migrate-legacy-v1":
		if command.Path == "" || command.Target == "" || command.RequestID == "" {
			return nil, fmt.Errorf("migrate_legacy_v1_to_v2 requires path (legacy v1 file), target (v2 bundle directory), and request_id")
		}
		if err := RequireFile(command.Path); err != nil {
			return nil, err
		}
		return e.MigrateLegacyV1RowsToV2(command.Path, command.Target, command.RequestID)
	case "restore_v2", "restore_export_v2", "restore-v2", "load_v2":
		if command.Path == "" || command.Target == "" {
			return nil, fmt.Errorf("restore_v2 requires path (v2 bundle directory) and target (fresh database directory)")
		}
		return e.RestoreV2Bundle(command.Path, command.Target)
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
