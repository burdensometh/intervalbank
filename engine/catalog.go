package engine

import "sort"

type OperationSpec struct {
	Name        string   `json:"name"`
	Mutating    bool     `json:"mutating"`
	Required    []string `json:"required"`
	Description string   `json:"description"`
}

func Catalog() []OperationSpec {
	operations := []OperationSpec{
		{Name: "correct", Mutating: true, Required: []string{"request_id", "recorded_at", "corrections"}, Description: "atomically apply one correction per key"},
		{Name: "query", Required: []string{"key", "valid_at", "recorded_at"}, Description: "read one bitemporal point through the index"},
		{Name: "query_reference", Required: []string{"key", "valid_at", "recorded_at"}, Description: "read one point by exhaustive row evaluation"},
		{Name: "range", Required: []string{"key", "valid_from", "recorded_at"}, Description: "read visible valid-time segments"},
		{Name: "timeline", Required: []string{"key", "recorded_at"}, Description: "return a canonical piecewise valid-time projection"},
		{Name: "diff", Required: []string{"key", "valid_at", "left_recorded_at", "right_recorded_at"}, Description: "compare one valid instant across two known times"},
		{Name: "diff_range", Required: []string{"key", "valid_from", "left_recorded_at", "right_recorded_at"}, Description: "compare a valid range across two known times"},
		{Name: "history", Required: []string{"key"}, Description: "list all stored row versions"},
		{Name: "changes", Required: []string{"key"}, Description: "list audit changes for one key"},
		{Name: "explain", Required: []string{"row_id"}, Description: "follow correction parent rows"},
		{Name: "proof", Required: []string{"row_id"}, Description: "bind a row to ancestry, receipt chain, and snapshot digest"},
		{Name: "verify", Description: "run row, index, lineage, receipt, and reference checks"},
		{Name: "checkpoint", Mutating: true, Description: "atomically write a durable state checkpoint"},
		{Name: "reopen", Mutating: true, Description: "reload checkpoint and committed journal frames"},
		{Name: "load_v1", Mutating: true, Required: []string{"path", "request_id"}, Description: "install a legacy v1 fact export into an empty bank"},
		{Name: "export", Mutating: true, Required: []string{"path"}, Description: "write a portable digest-bound generation export (v1 single file)"},
		{Name: "export_v2", Mutating: true, Required: []string{"path"}, Description: "write an incrementally reusable content-chunked v2 bundle generation"},
		{Name: "verify_v2", Required: []string{"path"}, Description: "verify root manifest chain, every chunk digest, and reconstructed state of a v2 bundle"},
		{Name: "migrate_v1_to_v2", Mutating: true, Required: []string{"path", "target"}, Description: "read a v1 export file and migrate it into a verified v2 chunked bundle"},
		{Name: "migrate_legacy_v1_to_v2", Mutating: true, Required: []string{"path", "target", "request_id"}, Description: "migrate the original intervalbank-v1 row fixture into a v2 bundle"},
		{Name: "restore_v2", Mutating: true, Required: []string{"path", "target"}, Description: "verify a v2 bundle and restore it into a fresh database directory"},
		{Name: "journal", Description: "inspect prepared and committed durable frames"},
		{Name: "workload", Description: "run indexed and exhaustive paths over a repeatable sparse history"},
		{Name: "stats", Description: "report generation, rows, keys, requests, and audit root"},
		{Name: "catalog", Description: "list protocol operations and required fields"},
	}
	for idx := range operations {
		sort.Strings(operations[idx].Required)
	}
	sort.Slice(operations, func(i, j int) bool { return operations[i].Name < operations[j].Name })
	return operations
}
