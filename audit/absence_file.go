package audit

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// WriteAbsenceProofFile atomically writes a verified absence proof as indented
// JSON. The file is self-contained: VerifyAbsenceProofFile needs neither the
// database nor the export envelope.
func WriteAbsenceProofFile(path string, proof AbsenceProof) error {
	if err := VerifyAbsenceProof(proof); err != nil {
		return fmt.Errorf("refusing to write invalid absence proof: %w", err)
	}
	encoded, err := json.MarshalIndent(proof, "", "  ")
	if err != nil {
		return err
	}
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	temporary := path + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(append(encoded, '\n')); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(temporary, path)
}

// ReadAbsenceProof decodes an absence proof file without verifying it.
func ReadAbsenceProof(path string) (AbsenceProof, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return AbsenceProof{}, err
	}
	var proof AbsenceProof
	if err := json.Unmarshal(data, &proof); err != nil {
		return AbsenceProof{}, fmt.Errorf("decode absence proof %s: %w", path, err)
	}
	return proof, nil
}

// VerifyAbsenceProofFile reads and fully verifies an exported absence proof.
// It is the offline entry point used by the CLI and by external auditors.
func VerifyAbsenceProofFile(path string) (AbsenceProof, error) {
	proof, err := ReadAbsenceProof(path)
	if err != nil {
		return AbsenceProof{}, err
	}
	if err := VerifyAbsenceProof(proof); err != nil {
		return AbsenceProof{}, fmt.Errorf("verify absence proof %s: %w", path, err)
	}
	return proof, nil
}
