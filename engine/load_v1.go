package engine

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"

	"intervalbank/temporal"
	"intervalbank/tx"
)

// LoadV1Options is the protocol/API shape for the v1 legacy import. The same
// command serves the original empty-bank install (when the bank is empty and
// no backfill options are supplied) and the new resumable backfill into a
// running bank.
type LoadV1Options struct {
	Path           string
	RequestID      string
	ImportID       string
	ConflictPolicy string
	KeyPolicies    map[string]string
	BatchSize      int
	RecordedAt     int64
	Fault          tx.FaultPoint
	FaultBatch     int
	MaxBatches     int
}

// PlainLegacyShape reports whether the command carries none of the new
// backfill controls, i.e. it is the original {path, request_id} v1 import.
func (o LoadV1Options) PlainLegacyShape() bool {
	return o.ImportID == "" && o.ConflictPolicy == "" && len(o.KeyPolicies) == 0 &&
		o.BatchSize == 0 && o.RecordedAt == 0 && o.Fault == "" &&
		o.FaultBatch == 0 && o.MaxBatches == 0
}

// LoadV1 reads and decodes a v1 legacy envelope and installs or backfills it.
// The returned report carries conflict details and resume progress.
func (e *Engine) LoadV1(options LoadV1Options) (tx.BackfillReport, error) {
	if options.Path == "" {
		return tx.BackfillReport{}, fmt.Errorf("load_v1 requires path")
	}
	if err := RequireFile(options.Path); err != nil {
		return tx.BackfillReport{}, err
	}
	data, err := os.ReadFile(options.Path)
	if err != nil {
		return tx.BackfillReport{}, err
	}
	digestSum := sha256.Sum256(data)
	fileDigest := hex.EncodeToString(digestSum[:])

	rows, err := temporal.DecodeLegacyBackfill(bytes.NewReader(data), options.RequestID)
	if err != nil {
		return tx.BackfillReport{}, err
	}

	state := e.database.DurableState()
	plainShape := options.ImportID == "" && options.ConflictPolicy == "" && len(options.KeyPolicies) == 0 &&
		options.BatchSize == 0 && options.RecordedAt == 0 &&
		options.Fault == "" && options.FaultBatch == 0 && options.MaxBatches == 0
	if plainShape {
		// The original protocol path registered the top-level request id via
		// InstallLegacy. Repeating the exact same plain command (now against a
		// non-empty bank) must replay that receipt instead of starting a
		// backfill that would conflict with the installed rows.
		if _, exists := state.Requests[options.RequestID]; exists {
			result, loadErr := e.LoadLegacyV1(options.Path, options.RequestID)
			if loadErr != nil {
				return tx.BackfillReport{}, loadErr
			}
			return emptyInstallReport(options, fileDigest, len(rows), result), nil
		}
		if state.Sequence == 0 && len(state.Rows) == 0 {
			// Preserve the original sequence-one install path exactly (stable
			// legacy row IDs, single audit receipt) for empty banks.
			result, loadErr := e.LoadLegacyV1(options.Path, options.RequestID)
			if loadErr != nil {
				return tx.BackfillReport{}, loadErr
			}
			return emptyInstallReport(options, fileDigest, len(rows), result), nil
		}
	}

	importID := options.ImportID
	if importID == "" {
		importID = options.RequestID
	}
	request := tx.BackfillRequest{
		ImportID:    importID,
		RequestID:   options.RequestID,
		Path:        options.Path,
		FileDigest:  fileDigest,
		Rows:        rows,
		Policy:      options.ConflictPolicy,
		KeyPolicies: options.KeyPolicies,
		BatchSize:   options.BatchSize,
		RecordedAt:  options.RecordedAt,
		Fault:       options.Fault,
		FaultBatch:  options.FaultBatch,
		MaxBatches:  options.MaxBatches,
	}
	return e.database.BackfillLegacy(request)
}

func emptyInstallReport(options LoadV1Options, fileDigest string, rowCount int, result tx.Result) tx.BackfillReport {
	return tx.BackfillReport{
		Mode:             "empty_v1_install",
		ImportID:         options.RequestID,
		RequestID:        options.RequestID,
		Path:             options.Path,
		FileDigest:       fileDigest,
		TotalRows:        rowCount,
		AcceptedRows:     rowCount,
		ImportedRows:     result.RowCount,
		Policy:           tx.BackfillPolicyReject,
		BatchSize:        rowCount,
		TotalBatches:     1,
		CompletedBatches: 1,
		Sequences:        []uint64{result.Sequence},
		AuditRoot:        result.AuditRoot,
		Status:           "completed",
		Replayed:         result.Replayed,
		BatchResults: []tx.BackfillBatchResult{{
			Batch: 0, RequestID: result.RequestID, Sequence: result.Sequence,
			AuditRoot: result.AuditRoot, Rows: result.RowCount, Replayed: result.Replayed,
		}},
	}
}

// LoadV1OptionsFromCommand maps the JSON-lines command vocabulary (including
// accepted aliases) onto the typed load options.
func LoadV1OptionsFromCommand(command Command) LoadV1Options {
	policy := firstNonEmpty(command.ConflictPolicy, command.Conflict, command.OnConflict, command.ConflictMode)
	// ImportID is only the caller's explicit progress-job identity; Engine
	// defaults it to RequestID when empty. Keeping it empty here lets a plain
	// {op:load_v1,path,request_id} call into an empty bank take the original
	// sequence-one install path.
	importID := firstNonEmpty(command.ImportID, command.JobID)
	batchSize := firstNonZero(command.BatchSize, command.ChunkSize, command.BatchRows)
	faultBatch := firstNonZero(command.FaultBatch, command.FaultAfterBatch)
	keyPolicies := mergeStringMaps(command.KeyPolicies, command.PerKeyPolicies, command.KeyPolicy, command.PerKey)
	return LoadV1Options{
		Path:           command.Path,
		RequestID:      command.RequestID,
		ImportID:       importID,
		ConflictPolicy: policy,
		KeyPolicies:    keyPolicies,
		BatchSize:      batchSize,
		RecordedAt:     command.RecordedAt,
		Fault:          command.Fault,
		FaultBatch:     faultBatch,
		MaxBatches:     command.MaxBatches,
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func firstNonZero(values ...int) int {
	for _, value := range values {
		if value != 0 {
			return value
		}
	}
	return 0
}

func mergeStringMaps(maps ...map[string]string) map[string]string {
	var out map[string]string
	for _, candidate := range maps {
		for key, value := range candidate {
			if out == nil {
				out = make(map[string]string)
			}
			// Earlier maps win so the primary field has precedence.
			if _, exists := out[key]; !exists {
				out[key] = value
			}
		}
	}
	return out
}
