package engine

import (
	"fmt"
	"sort"
	"sync"

	"intervalbank/temporal"
	"intervalbank/tx"
)

// BranchRegistry holds in-session branch snapshots for the JSON-lines
// protocol. Durable merge commits land in the journal like every other
// commit; the snapshots themselves are working state passed between commands.
type BranchRegistry struct {
	mu       sync.RWMutex
	branches map[string]tx.BranchSnapshot
}

func NewBranchRegistry() *BranchRegistry {
	return &BranchRegistry{branches: make(map[string]tx.BranchSnapshot)}
}

func (r *BranchRegistry) Put(snapshot tx.BranchSnapshot) error {
	if snapshot.Name == "" {
		return fmt.Errorf("branch name is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.branches[snapshot.Name] = snapshot
	return nil
}

func (r *BranchRegistry) Get(name string) (tx.BranchSnapshot, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	snapshot, ok := r.branches[name]
	if !ok {
		return tx.BranchSnapshot{}, fmt.Errorf("unknown branch %q", name)
	}
	return snapshot, nil
}

func (r *BranchRegistry) List() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.branches))
	for name := range r.branches {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// WireResolution is the JSON-lines form of one conflict adjudication.
type WireResolution struct {
	ConflictID string `json:"conflict_id"`
	Side       string `json:"side"`
}

type BranchReport struct {
	Name      string `json:"name"`
	Sequence  uint64 `json:"sequence"`
	AuditRoot string `json:"audit_root"`
	Rows      int    `json:"rows"`
}

func (e *Engine) SaveBranch(name string) (BranchReport, error) {
	snapshot, err := e.database.Branch(name)
	if err != nil {
		return BranchReport{}, err
	}
	if err := e.branches.Put(snapshot); err != nil {
		return BranchReport{}, err
	}
	return BranchReport{Name: snapshot.Name, Sequence: snapshot.Sequence, AuditRoot: snapshot.AuditRoot, Rows: len(snapshot.Rows)}, nil
}

func (e *Engine) ListBranches() []string { return e.branches.List() }

// PlanMerge runs the pure three-way comparison and returns auto-merged
// segments plus the conflicts the caller must adjudicate. Nothing is written.
func (e *Engine) PlanMerge(baseName, leftName, rightName string) (tx.MergePlan, error) {
	base, err := e.branches.Get(baseName)
	if err != nil {
		return tx.MergePlan{}, err
	}
	left, err := e.branches.Get(leftName)
	if err != nil {
		return tx.MergePlan{}, err
	}
	right, err := e.branches.Get(rightName)
	if err != nil {
		return tx.MergePlan{}, err
	}
	return tx.PlanBranchMerge(base, left, right)
}

// Merge commits a three-way merge with one record time and one audit receipt.
// Unresolved conflicts make the request fail with zero durable effect.
func (e *Engine) Merge(requestID string, recordedAt int64, baseName, leftName, rightName string, wire []WireResolution, expectedSeq *uint64, fault tx.FaultPoint) (tx.MergeResult, error) {
	base, err := e.branches.Get(baseName)
	if err != nil {
		return tx.MergeResult{}, err
	}
	left, err := e.branches.Get(leftName)
	if err != nil {
		return tx.MergeResult{}, err
	}
	right, err := e.branches.Get(rightName)
	if err != nil {
		return tx.MergeResult{}, err
	}
	resolutions := make([]tx.MergeResolution, 0, len(wire))
	for idx, item := range wire {
		side := temporal.MergeSide(item.Side)
		if side != temporal.MergeSideLeft && side != temporal.MergeSideRight {
			return tx.MergeResult{}, fmt.Errorf("resolution %d: side must be %q or %q", idx, temporal.MergeSideLeft, temporal.MergeSideRight)
		}
		resolutions = append(resolutions, tx.MergeResolution{ConflictID: item.ConflictID, Side: side})
	}
	return e.database.MergeBranches(tx.MergeRequest{
		RequestID:   requestID,
		RecordedAt:  recordedAt,
		Base:        base,
		Left:        left,
		Right:       right,
		Resolutions: resolutions,
		ExpectedSeq: expectedSeq,
		Fault:       fault,
	})
}
