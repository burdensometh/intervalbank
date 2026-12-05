package engine

import (
	"encoding/json"
	"fmt"
	"os"

	"intervalbank/audit"
	"intervalbank/tx"
)

func fileSize(path string) (int, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return int(info.Size()), nil
}

// AbsenceProof builds a portable proof that key is not live-visible at
// (validAt, recordedAt). The proof is self-contained and can be verified
// offline with audit.VerifyAbsenceProof or the intervalbank verify-absence
// CLI subcommand.
func (e *Engine) AbsenceProof(key string, validAt, recordedAt int64) (audit.AbsenceProof, error) {
	snapshot := e.database.Snapshot()
	return audit.ProveAbsence(snapshot.Rows, snapshot.Ledger, key, validAt, recordedAt)
}

// ProveAbsence is the explicitly named alias of AbsenceProof.
func (e *Engine) ProveAbsence(key string, validAt, recordedAt int64) (audit.AbsenceProof, error) {
	return e.AbsenceProof(key, validAt, recordedAt)
}

// AbsenceProofFileReceipt describes a proof written to a portable file.
type AbsenceProofFileReceipt struct {
	Path               string                    `json:"path"`
	Format             string                    `json:"format"`
	Key                string                    `json:"key"`
	ValidAt            int64                     `json:"valid_at"`
	RecordedAt         int64                     `json:"recorded_at"`
	Kind               audit.AbsenceKind         `json:"kind"`
	GenerationSequence uint64                    `json:"generation_sequence"`
	GenerationRoot     string                    `json:"generation_root"`
	ProducedRoot       string                    `json:"produced_root"`
	ProofDigest        string                    `json:"proof_digest"`
	Bytes              int                       `json:"bytes"`
	Summary            audit.AbsenceProofSummary `json:"summary"`
}

// WriteAbsenceProofFile produces the absence proof and atomically exports it
// to path. The returned proof is the same sealed envelope written to disk.
func (e *Engine) WriteAbsenceProofFile(path, key string, validAt, recordedAt int64) (audit.AbsenceProof, AbsenceProofFileReceipt, error) {
	proof, err := e.AbsenceProof(key, validAt, recordedAt)
	if err != nil {
		return audit.AbsenceProof{}, AbsenceProofFileReceipt{}, err
	}
	if err := audit.WriteAbsenceProofFile(path, proof); err != nil {
		return audit.AbsenceProof{}, AbsenceProofFileReceipt{}, err
	}
	info, err := fileSize(path)
	if err != nil {
		return audit.AbsenceProof{}, AbsenceProofFileReceipt{}, err
	}
	receipt := AbsenceProofFileReceipt{
		Path: path, Format: proof.Format, Key: proof.Key, ValidAt: proof.ValidAt, RecordedAt: proof.RecordedAt,
		Kind: proof.Kind, GenerationSequence: proof.Generation.Sequence, GenerationRoot: proof.Generation.Root,
		ProducedRoot: proof.HistoryChain.FinalRoot, ProofDigest: proof.ProofDigest, Bytes: info, Summary: proof.Summary(),
	}
	return proof, receipt, nil
}

// AbsenceVerificationReport is the result of verifying an exported proof,
// optionally bound to a full export envelope.
type AbsenceVerificationReport struct {
	Verified bool `json:"verified"`
	audit.AbsenceProofSummary
	ExportBound bool   `json:"export_bound,omitempty"`
	ExportPath  string `json:"export_path,omitempty"`
}

// AbsenceProofCommand handles the absence_proof protocol operation, returning
// the sealed proof inline or writing it to proof_path/path.
func (e *Engine) AbsenceProofCommand(command Command) (any, error) {
	if command.Key == "" {
		return nil, fmt.Errorf("absence_proof requires key")
	}
	proof, err := e.AbsenceProof(command.Key, command.ValidAt, command.RecordedAt)
	if err != nil {
		return nil, err
	}
	path := command.ProofPath
	if path == "" {
		path = command.Path
	}
	if path == "" {
		return proof, nil
	}
	if err := audit.WriteAbsenceProofFile(path, proof); err != nil {
		return nil, err
	}
	info, err := fileSize(path)
	if err != nil {
		return nil, err
	}
	return AbsenceProofFileReceipt{
		Path: path, Format: proof.Format, Key: proof.Key, ValidAt: proof.ValidAt, RecordedAt: proof.RecordedAt,
		Kind: proof.Kind, GenerationSequence: proof.Generation.Sequence, GenerationRoot: proof.Generation.Root,
		ProducedRoot: proof.HistoryChain.FinalRoot, ProofDigest: proof.ProofDigest, Bytes: info, Summary: proof.Summary(),
	}, nil
}

// VerifyAbsenceCommand verifies an inline proof or a proof file. When
// export_path is supplied it also binds the proof to that digest-verified
// export envelope. Verification itself never touches the live database.
func (e *Engine) VerifyAbsenceCommand(command Command) (AbsenceVerificationReport, error) {
	var proof audit.AbsenceProof
	switch {
	case len(command.Proof) > 0:
		if err := json.Unmarshal(command.Proof, &proof); err != nil {
			return AbsenceVerificationReport{}, fmt.Errorf("decode inline absence proof: %w", err)
		}
	case command.ProofPath != "" || command.Path != "":
		path := command.ProofPath
		if path == "" {
			path = command.Path
		}
		verified, err := audit.VerifyAbsenceProofFile(path)
		if err != nil {
			return AbsenceVerificationReport{}, err
		}
		proof = verified
	default:
		return AbsenceVerificationReport{}, fmt.Errorf("verify_absence_proof requires proof_path/path or an inline proof")
	}
	if err := audit.VerifyAbsenceProof(proof); err != nil {
		return AbsenceVerificationReport{}, err
	}
	report := AbsenceVerificationReport{Verified: true, AbsenceProofSummary: proof.Summary()}
	if command.ExportPath != "" {
		envelope, err := tx.ReadExport(command.ExportPath)
		if err != nil {
			return AbsenceVerificationReport{}, fmt.Errorf("read export %s: %w", command.ExportPath, err)
		}
		if err := tx.VerifyAbsenceProofExport(proof, envelope); err != nil {
			return AbsenceVerificationReport{}, err
		}
		report.ExportBound = true
		report.ExportPath = command.ExportPath
	}
	return report, nil
}
