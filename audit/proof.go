package audit

import (
	"fmt"
	"sort"

	"intervalbank/temporal"
)

// ChainProof is a portable contiguous suffix of the audit ledger. The anchor
// is trusted by the verifier; every included receipt proves the next root.
type ChainProof struct {
	AnchorSequence uint64    `json:"anchor_sequence"`
	AnchorRoot     string    `json:"anchor_root"`
	Receipts       []Receipt `json:"receipts"`
	FinalSequence  uint64    `json:"final_sequence"`
	FinalRoot      string    `json:"final_root"`
}

func (l *Ledger) ProofAfter(sequence uint64) (ChainProof, error) {
	if sequence > l.LastSequence() {
		return ChainProof{}, fmt.Errorf("anchor sequence %d exceeds ledger %d", sequence, l.LastSequence())
	}
	anchor := GenesisRoot
	if sequence > 0 {
		anchor = l.Receipts[sequence-1].Root
	}
	proof := ChainProof{AnchorSequence: sequence, AnchorRoot: anchor, FinalSequence: l.LastSequence(), FinalRoot: l.Root()}
	for _, receipt := range l.Receipts[sequence:] {
		proof.Receipts = append(proof.Receipts, cloneReceipt(receipt))
	}
	return proof, nil
}

func VerifyChainProof(proof ChainProof) error {
	if proof.AnchorRoot == "" || proof.FinalRoot == "" {
		return fmt.Errorf("proof roots are required")
	}
	sequence := proof.AnchorSequence
	root := proof.AnchorRoot
	for idx, receipt := range proof.Receipts {
		if receipt.Sequence != sequence+1 {
			return fmt.Errorf("proof receipt %d sequence %d does not follow %d", idx, receipt.Sequence, sequence)
		}
		if receipt.PreviousRoot != root {
			return fmt.Errorf("proof receipt %d does not extend root %s", idx, root)
		}
		expected, err := receiptRoot(receipt)
		if err != nil {
			return err
		}
		if expected != receipt.Root {
			return fmt.Errorf("proof receipt %d has invalid root", idx)
		}
		sequence = receipt.Sequence
		root = receipt.Root
	}
	if sequence != proof.FinalSequence || root != proof.FinalRoot {
		return fmt.Errorf("proof ends at %d/%s, envelope declares %d/%s", sequence, root, proof.FinalSequence, proof.FinalRoot)
	}
	return nil
}

type RowProof struct {
	Row            temporal.Row   `json:"row"`
	Ancestors      []temporal.Row `json:"ancestors"`
	IntroducedBy   Receipt        `json:"introduced_by"`
	Chain          ChainProof     `json:"chain"`
	SnapshotDigest string         `json:"snapshot_digest"`
}

// ProveRow binds one row to the receipt that introduced it, its complete
// parent ancestry, the subsequent receipt chain, and the final row snapshot.
func ProveRow(rows []temporal.Row, ledger *Ledger, rowID string) (RowProof, error) {
	byID := make(map[string]temporal.Row, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	row, ok := byID[rowID]
	if !ok {
		return RowProof{}, fmt.Errorf("unknown row %s", rowID)
	}
	ancestors, err := ExplainParents(rows, rowID)
	if err != nil {
		return RowProof{}, err
	}
	receipt, ok := ledger.ReceiptAt(row.Sequence)
	if !ok {
		return RowProof{}, fmt.Errorf("row %s refers to missing sequence %d", row.ID, row.Sequence)
	}
	found := false
	for _, change := range receipt.Changes {
		for _, created := range change.Created {
			if created == row.ID {
				found = true
			}
		}
	}
	if !found {
		return RowProof{}, fmt.Errorf("receipt %d does not introduce row %s", receipt.Sequence, row.ID)
	}
	chain, err := ledger.ProofAfter(row.Sequence - 1)
	if err != nil {
		return RowProof{}, err
	}
	digest, err := SnapshotDigest(rows, ledger.Root(), ledger.LastSequence())
	if err != nil {
		return RowProof{}, err
	}
	return RowProof{Row: row.Clone(), Ancestors: ancestors, IntroducedBy: receipt, Chain: chain, SnapshotDigest: digest}, nil
}

func VerifyRowProof(proof RowProof, finalRows []temporal.Row) error {
	if err := VerifyChainProof(proof.Chain); err != nil {
		return err
	}
	if proof.IntroducedBy.Sequence != proof.Row.Sequence || proof.IntroducedBy.Root != proof.Chain.Receipts[0].Root {
		return fmt.Errorf("row introduction is not the first proof receipt")
	}
	found := false
	for _, change := range proof.IntroducedBy.Changes {
		for _, created := range change.Created {
			if created == proof.Row.ID {
				found = true
			}
		}
	}
	if !found {
		return fmt.Errorf("introduction receipt does not create row")
	}
	parents := make(map[string]temporal.Row, len(proof.Ancestors))
	for _, ancestor := range proof.Ancestors {
		parents[ancestor.ID] = ancestor
	}
	for _, parentID := range proof.Row.Parents {
		if _, ok := parents[parentID]; !ok {
			return fmt.Errorf("proof omits direct parent %s", parentID)
		}
	}
	digest, err := SnapshotDigest(finalRows, proof.Chain.FinalRoot, proof.Chain.FinalSequence)
	if err != nil {
		return err
	}
	if digest != proof.SnapshotDigest {
		return fmt.Errorf("snapshot digest mismatch")
	}
	return nil
}

type KeyProof struct {
	Key       string     `json:"key"`
	Rows      []RowProof `json:"rows"`
	FinalRoot string     `json:"final_root"`
	Sequence  uint64     `json:"sequence"`
}

func ProveKey(rows []temporal.Row, ledger *Ledger, key string) (KeyProof, error) {
	proof := KeyProof{Key: key, FinalRoot: ledger.Root(), Sequence: ledger.LastSequence()}
	ids := make([]string, 0)
	for _, row := range rows {
		if row.Key == key {
			ids = append(ids, row.ID)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		rowProof, err := ProveRow(rows, ledger, id)
		if err != nil {
			return KeyProof{}, err
		}
		proof.Rows = append(proof.Rows, rowProof)
	}
	return proof, nil
}
