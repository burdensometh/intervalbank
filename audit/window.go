package audit

import (
	"fmt"
	"sort"
)

type ReceiptWindow struct {
	FromExclusive uint64    `json:"from_exclusive"`
	ToInclusive   uint64    `json:"to_inclusive"`
	AnchorRoot    string    `json:"anchor_root"`
	FinalRoot     string    `json:"final_root"`
	Receipts      []Receipt `json:"receipts"`
	RequestIDs    []string  `json:"request_ids"`
}

func (l *Ledger) Window(fromExclusive, toInclusive uint64) (ReceiptWindow, error) {
	if fromExclusive > toInclusive || toInclusive > l.LastSequence() {
		return ReceiptWindow{}, fmt.Errorf("invalid receipt window (%d,%d] for ledger %d", fromExclusive, toInclusive, l.LastSequence())
	}
	anchor := GenesisRoot
	if fromExclusive > 0 {
		anchor = l.Receipts[fromExclusive-1].Root
	}
	window := ReceiptWindow{FromExclusive: fromExclusive, ToInclusive: toInclusive, AnchorRoot: anchor, FinalRoot: anchor}
	seenRequests := make(map[string]struct{})
	for sequence := fromExclusive + 1; sequence <= toInclusive; sequence++ {
		receipt := cloneReceipt(l.Receipts[sequence-1])
		window.Receipts = append(window.Receipts, receipt)
		window.FinalRoot = receipt.Root
		seenRequests[receipt.RequestID] = struct{}{}
	}
	for requestID := range seenRequests {
		window.RequestIDs = append(window.RequestIDs, requestID)
	}
	sort.Strings(window.RequestIDs)
	return window, nil
}

func VerifyReceiptWindow(window ReceiptWindow) error {
	if window.FromExclusive > window.ToInclusive {
		return fmt.Errorf("reversed receipt window")
	}
	root := window.AnchorRoot
	sequence := window.FromExclusive
	requests := make(map[string]struct{})
	for idx, receipt := range window.Receipts {
		if receipt.Sequence != sequence+1 {
			return fmt.Errorf("receipt %d has sequence %d after %d", idx, receipt.Sequence, sequence)
		}
		if receipt.PreviousRoot != root {
			return fmt.Errorf("receipt %d does not extend anchor chain", idx)
		}
		expected, err := receiptRoot(receipt)
		if err != nil {
			return err
		}
		if expected != receipt.Root {
			return fmt.Errorf("receipt %d root is invalid", idx)
		}
		root = receipt.Root
		sequence = receipt.Sequence
		requests[receipt.RequestID] = struct{}{}
	}
	if sequence != window.ToInclusive || root != window.FinalRoot {
		return fmt.Errorf("receipt window endpoint mismatch")
	}
	declared := append([]string(nil), window.RequestIDs...)
	sort.Strings(declared)
	actual := make([]string, 0, len(requests))
	for requestID := range requests {
		actual = append(actual, requestID)
	}
	sort.Strings(actual)
	if len(declared) != len(actual) {
		return fmt.Errorf("receipt request index length mismatch")
	}
	for idx := range declared {
		if declared[idx] != actual[idx] {
			return fmt.Errorf("receipt request index mismatch")
		}
	}
	return nil
}

type RootObservation struct {
	RecordedAt int64  `json:"recorded_at"`
	Sequence   uint64 `json:"sequence"`
	Root       string `json:"root"`
}

func (l *Ledger) ObserveRoots(recordedTimes []int64) []RootObservation {
	times := append([]int64(nil), recordedTimes...)
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	observations := make([]RootObservation, 0, len(times))
	position := 0
	sequence := uint64(0)
	root := GenesisRoot
	for _, recordedAt := range times {
		for position < len(l.Receipts) && l.Receipts[position].RecordedAt <= recordedAt {
			sequence = l.Receipts[position].Sequence
			root = l.Receipts[position].Root
			position++
		}
		observations = append(observations, RootObservation{RecordedAt: recordedAt, Sequence: sequence, Root: root})
	}
	return observations
}
