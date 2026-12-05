package engine

import (
	"intervalbank/tx"
)

// ExportV2 writes the current database state as a new generation of the
// incrementally reusable content-chunked v2 bundle at path.
func (e *Engine) ExportV2(path string) (*tx.V2ExportReport, error) {
	return e.database.ExportV2(path)
}

// VerifyExportV2 fully verifies a v2 chunked bundle and returns its report.
func (e *Engine) VerifyExportV2(path string) (tx.V2VerificationReport, error) {
	bundle, err := tx.ReadV2Bundle(path)
	if err != nil {
		return tx.V2VerificationReport{}, err
	}
	return bundle.Report, nil
}

// MigrateExportV1ToV2 converts a verified intervalbank-export-v1 file into a
// v2 chunked bundle. Queries, idempotency receipts, and the audit chain are
// reconstructed exactly from the same durable state.
func (e *Engine) MigrateExportV1ToV2(v1Path, bundlePath string) (*tx.V2ExportReport, error) {
	return tx.MigrateExportV1ToV2(v1Path, bundlePath)
}

// MigrateLegacyV1RowsToV2 converts the original intervalbank-v1 row fixture
// (examples/legacy-v1.json shape) into a v2 chunked bundle through the same
// legacy import semantics as the load_v1 protocol operation.
func (e *Engine) MigrateLegacyV1RowsToV2(legacyPath, bundlePath, requestID string) (*tx.V2ExportReport, error) {
	return tx.MigrateLegacyV1RowsToV2(legacyPath, bundlePath, requestID)
}

// RestoreV2Bundle verifies a v2 bundle and restores it into a fresh target
// database directory, returning a summary of the restored generation.
func (e *Engine) RestoreV2Bundle(bundlePath, targetDir string) (map[string]any, error) {
	database, err := tx.RestoreV2(bundlePath, targetDir)
	if err != nil {
		return nil, err
	}
	state := database.DurableState()
	validation := database.Validate()
	return map[string]any{
		"restored_directory": targetDir,
		"bundle_directory":   bundlePath,
		"sequence":           state.Sequence,
		"last_recorded_at":   state.LastRecordedAt,
		"audit_root":         state.Ledger.Root(),
		"rows":               len(state.Rows),
		"requests":           len(state.Requests),
		"healthy":            validation.Healthy,
		"problems":           validation.Problems,
	}, nil
}
