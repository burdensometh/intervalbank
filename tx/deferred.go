package tx

import (
	"fmt"
	"sort"

	"intervalbank/temporal"
	"intervalbank/write"
)

// DeferredStatus is the lifecycle state of a registered deferred correction
// group. Only active groups ever become published facts.
type DeferredStatus string

const (
	// DeferredPending waits for its maturity instant before it can apply.
	DeferredPending DeferredStatus = "pending"
	// DeferredBlocked matured but the captured old-row conditions no longer hold.
	DeferredBlocked DeferredStatus = "blocked"
	// DeferredActive was applied and became a normal committed correction.
	DeferredActive DeferredStatus = "active"
	// DeferredCancelled was explicitly revoked before it could apply.
	DeferredCancelled DeferredStatus = "cancelled"
)

// DeferredCondition captures the facts a deferred correction expected to
// replace. Each entry records one current row that overlapped the requested
// valid interval at registration. Maturity re-checks that the observed value
// still covers that interval rather than requiring the same row identity to
// survive, since unrelated corrections may legitimately split a source row.
type DeferredCondition struct {
	RowID       string            `json:"row_id"`
	Key         string            `json:"key"`
	Valid       temporal.Interval `json:"valid"`
	Value       temporal.Value    `json:"value"`
	Tombstone   bool              `json:"tombstone,omitempty"`
	ExpectValid temporal.Interval `json:"expect_valid"`
}

// DeferredGroup is a group of corrections that are registered ahead of a
// maturity instant. Until the group activates it is never treated as a
// published fact by queries, proofs, or exports.
type DeferredGroup struct {
	ID              string              `json:"id"`
	RequestID       string              `json:"request_id"`
	Status          DeferredStatus      `json:"status"`
	Corrections     []write.Correction  `json:"corrections"`
	AppliedAt       int64               `json:"applied_at"`
	MaturesAt       int64               `json:"matures_at"`
	Conditions      []DeferredCondition `json:"conditions,omitempty"`
	ActivatedSeq    uint64              `json:"activated_sequence,omitempty"`
	ActivatedTxn    string              `json:"activated_transaction,omitempty"`
	BlockReason     string              `json:"block_reason,omitempty"`
	CancelledAt     *int64              `json:"cancelled_at,omitempty"`
	RegistrationTxn string              `json:"registration_transaction"`
}

// RegistrationRequestID returns the original client request id. It is kept as
// an explicit method so callers cannot confuse it with the namespaced request
// id used by the activation commit.
func (g DeferredGroup) RegistrationRequestID() string { return g.RequestID }

func (g DeferredGroup) terminal() bool {
	return g.Status == DeferredActive || g.Status == DeferredCancelled
}

// Clone returns a deep copy that shares no mutable slice or map storage.
func (g DeferredGroup) Clone() DeferredGroup {
	out := g
	out.Corrections = make([]write.Correction, len(g.Corrections))
	for idx, correction := range g.Corrections {
		out.Corrections[idx] = cloneCorrection(correction)
	}
	out.Conditions = append([]DeferredCondition(nil), g.Conditions...)
	return out
}

func cloneCorrection(correction write.Correction) write.Correction {
	out := correction
	out.Value.Raw = append(temporal.Value{}.Raw[:0], correction.Value.Raw...)
	if correction.Attributes != nil {
		out.Attributes = make(map[string]string, len(correction.Attributes))
		for key, value := range correction.Attributes {
			out.Attributes[key] = value
		}
	}
	return out
}

func cloneDeferred(groups map[string]DeferredGroup) map[string]DeferredGroup {
	out := make(map[string]DeferredGroup, len(groups))
	for id, group := range groups {
		out[id] = group.Clone()
	}
	return out
}

// sortedDeferredGroups returns groups in a deterministic order for reports.
func sortedDeferredGroups(groups map[string]DeferredGroup) []DeferredGroup {
	out := make([]DeferredGroup, 0, len(groups))
	for _, group := range groups {
		out = append(out, group.Clone())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].AppliedAt != out[j].AppliedAt {
			return out[i].AppliedAt < out[j].AppliedAt
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// validateDeferredRegistry checks lifecycle invariants independently of the
// journal that produced the registry.
func validateDeferredRegistry(groups map[string]DeferredGroup) error {
	for id, group := range groups {
		if group.ID != id {
			return fmt.Errorf("deferred group %q stored under id %q", group.ID, id)
		}
		if group.RegistrationTxn == "" {
			return fmt.Errorf("deferred group %q lacks registration identity", id)
		}
		if len(group.Corrections) == 0 {
			return fmt.Errorf("deferred group %q has no corrections", id)
		}
		seen := make(map[string]struct{}, len(group.Corrections))
		for _, correction := range group.Corrections {
			if err := correction.Validate(); err != nil {
				return fmt.Errorf("deferred group %q: %w", id, err)
			}
			if _, dup := seen[correction.Key]; dup {
				return fmt.Errorf("deferred group %q repeats key %q", id, correction.Key)
			}
			seen[correction.Key] = struct{}{}
		}
		switch group.Status {
		case DeferredPending, DeferredBlocked, DeferredActive, DeferredCancelled:
		default:
			return fmt.Errorf("deferred group %q has invalid status %q", id, group.Status)
		}
		if group.Status == DeferredActive {
			if group.ActivatedSeq == 0 || group.ActivatedTxn == "" {
				return fmt.Errorf("active deferred group %q lacks activation identity", id)
			}
			if group.BlockReason != "" {
				return fmt.Errorf("active deferred group %q carries a block reason", id)
			}
		}
		if group.Status == DeferredBlocked && group.BlockReason == "" {
			return fmt.Errorf("blocked deferred group %q lacks a block reason", id)
		}
		if group.Status == DeferredCancelled && group.CancelledAt == nil {
			return fmt.Errorf("cancelled deferred group %q lacks a cancel time", id)
		}
	}
	return nil
}
