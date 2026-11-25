package audit

import "fmt"

// Anchor summarizes a verified prefix. It is suitable for exporting a proof
// boundary, not for deleting local receipts without a separate retention
// policy and durable row provenance.
type Anchor struct {
	Sequence uint64 `json:"sequence"`
	Root     string `json:"root"`
	Requests int    `json:"requests"`
	Changes  int    `json:"changes"`
	Created  int    `json:"created"`
	Closed   int    `json:"closed"`
	Digest   string `json:"digest"`
}

func (l *Ledger) AnchorAt(sequence uint64) (Anchor, error) {
	if sequence > l.LastSequence() {
		return Anchor{}, fmt.Errorf("anchor sequence %d exceeds ledger %d", sequence, l.LastSequence())
	}
	anchor := Anchor{Sequence: sequence, Root: GenesisRoot}
	requestSet := make(map[string]struct{})
	for _, receipt := range l.Receipts[:sequence] {
		anchor.Root = receipt.Root
		requestSet[receipt.RequestID] = struct{}{}
		anchor.Changes += len(receipt.Changes)
		for _, change := range receipt.Changes {
			anchor.Created += len(change.Created)
			anchor.Closed += len(change.Closed)
		}
	}
	anchor.Requests = len(requestSet)
	digest, err := RequestDigest(struct {
		Sequence uint64 `json:"sequence"`
		Root     string `json:"root"`
		Requests int    `json:"requests"`
		Changes  int    `json:"changes"`
		Created  int    `json:"created"`
		Closed   int    `json:"closed"`
	}{anchor.Sequence, anchor.Root, anchor.Requests, anchor.Changes, anchor.Created, anchor.Closed})
	if err != nil {
		return Anchor{}, err
	}
	anchor.Digest = digest
	return anchor, nil
}

func VerifyAnchor(anchor Anchor) error {
	if anchor.Root == "" || anchor.Digest == "" {
		return fmt.Errorf("anchor root and digest are required")
	}
	digest, err := RequestDigest(struct {
		Sequence uint64 `json:"sequence"`
		Root     string `json:"root"`
		Requests int    `json:"requests"`
		Changes  int    `json:"changes"`
		Created  int    `json:"created"`
		Closed   int    `json:"closed"`
	}{anchor.Sequence, anchor.Root, anchor.Requests, anchor.Changes, anchor.Created, anchor.Closed})
	if err != nil {
		return err
	}
	if digest != anchor.Digest {
		return fmt.Errorf("anchor digest mismatch")
	}
	return nil
}
