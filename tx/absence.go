package tx

import (
	"encoding/json"
	"fmt"

	"intervalbank/audit"
	"intervalbank/temporal"
)

// VerifyAbsenceProofExport verifies a self-contained absence proof and then
// binds it to a digest-verified export envelope produced from the same
// generation: the proof's producing chain tip must equal the export audit
// root/sequence, and every key row embedded in the proof must exist in the
// export byte-for-byte while every export row for the key must be present in
// the proof. This is the "export then verify offline" path that uses the
// full portable export as the trusted generation artifact.
func VerifyAbsenceProofExport(proof audit.AbsenceProof, envelope ExportEnvelope) error {
	if err := audit.VerifyAbsenceProof(proof); err != nil {
		return err
	}
	if err := VerifyExport(envelope); err != nil {
		return fmt.Errorf("export envelope: %w", err)
	}
	if proof.HistoryChain.FinalSequence != envelope.Sequence || proof.HistoryChain.FinalRoot != envelope.AuditRoot {
		return fmt.Errorf("absence proof producing tip %d/%s does not match export %d/%s",
			proof.HistoryChain.FinalSequence, audit.ShortRoot(proof.HistoryChain.FinalRoot),
			envelope.Sequence, audit.ShortRoot(envelope.AuditRoot))
	}
	exportRows := make(map[string]temporal.Row, len(envelope.Rows))
	for _, row := range envelope.Rows {
		exportRows[row.ID] = row
	}
	proofIDs := make(map[string]struct{}, len(proof.KeyRows))
	for _, proofRow := range proof.KeyRows {
		proofIDs[proofRow.ID] = struct{}{}
		exportRow, ok := exportRows[proofRow.ID]
		if !ok {
			return fmt.Errorf("absence proof key row %s is absent from the export", proofRow.ID)
		}
		proofBytes, err := json.Marshal(proofRow)
		if err != nil {
			return err
		}
		exportBytes, err := json.Marshal(exportRow)
		if err != nil {
			return err
		}
		if string(proofBytes) != string(exportBytes) {
			return fmt.Errorf("absence proof key row %s differs from the exported row", proofRow.ID)
		}
	}
	for _, exportRow := range envelope.Rows {
		if exportRow.Key != proof.Key {
			continue
		}
		if _, ok := proofIDs[exportRow.ID]; !ok {
			return fmt.Errorf("export key row %s is omitted from the absence proof", exportRow.ID)
		}
	}
	return nil
}
