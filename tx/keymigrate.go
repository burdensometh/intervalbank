package tx

import (
	"fmt"

	"intervalbank/audit"
	"intervalbank/temporal"
)

// migrateLegacyStateKeys upgrades a DurableState decoded from a pre-migration
// artifact (checkpoint v2, journal v2 prepare frame, or export v1) whose key
// strings were the raw bytes of the old string-key model. It rewrites every
// key-bearing projection — rows, audit receipt changes, and idempotent
// request results — to the canonical binary-safe encoding
// (temporal.Key.Encode) using the legacy raw rule, so a literal key that
// began with "b64:" keeps its identity instead of being decoded as a wire
// payload.
//
// The audit hash chain commits to the exact key strings, so after rewriting
// keys the chain is re-derived with canonical change ordering and roots. For
// ordinary printable keys the canonical encoding is the original string and
// every root is unchanged. Request receipts embedded in the idempotency
// registry point at the re-derived root for their sequence.
func migrateLegacyStateKeys(state *DurableState) error {
	if state == nil {
		return nil
	}
	for idx := range state.Rows {
		state.Rows[idx].Key = temporal.LegacyCanonicalKey(state.Rows[idx].Key)
	}
	for receiptIdx := range state.Ledger.Receipts {
		receipt := &state.Ledger.Receipts[receiptIdx]
		for changeIdx := range receipt.Changes {
			receipt.Changes[changeIdx].Key = temporal.LegacyCanonicalKey(receipt.Changes[changeIdx].Key)
		}
	}
	for requestID, record := range state.Requests {
		for changeIdx := range record.Result.Changes {
			record.Result.Changes[changeIdx].Key = temporal.LegacyCanonicalKey(record.Result.Changes[changeIdx].Key)
		}
		state.Requests[requestID] = record
	}
	if err := audit.RechainLedger(&state.Ledger); err != nil {
		return fmt.Errorf("rechain audit ledger after key migration: %w", err)
	}
	for requestID, record := range state.Requests {
		if record.Result.Sequence > 0 && int(record.Result.Sequence) <= len(state.Ledger.Receipts) {
			record.Result.AuditRoot = state.Ledger.Receipts[record.Result.Sequence-1].Root
			state.Requests[requestID] = record
		}
	}
	return nil
}
