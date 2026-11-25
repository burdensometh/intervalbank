package query

import (
	"fmt"
	"sort"
)

type PointRequest struct {
	ID         string `json:"id"`
	Key        string `json:"key"`
	ValidAt    int64  `json:"valid_at"`
	RecordedAt int64  `json:"recorded_at"`
}

type PointResponse struct {
	ID     string `json:"id"`
	Result Result `json:"result"`
	Error  string `json:"error,omitempty"`
}

type BatchReport struct {
	Sequence   uint64          `json:"sequence"`
	Requests   int             `json:"requests"`
	Succeeded  int             `json:"succeeded"`
	Failed     int             `json:"failed"`
	Candidates int             `json:"candidates"`
	Responses  []PointResponse `json:"responses"`
}

func BatchPoints(snapshot Snapshot, requests []PointRequest) (BatchReport, error) {
	if len(requests) > 1000000 {
		return BatchReport{}, fmt.Errorf("point batch exceeds one million requests")
	}
	ids := make(map[string]struct{}, len(requests))
	for idx, request := range requests {
		if request.ID == "" {
			return BatchReport{}, fmt.Errorf("request %d has empty id", idx)
		}
		if _, duplicate := ids[request.ID]; duplicate {
			return BatchReport{}, fmt.Errorf("duplicate point request id %q", request.ID)
		}
		ids[request.ID] = struct{}{}
	}
	report := BatchReport{Sequence: snapshot.Sequence, Requests: len(requests), Responses: make([]PointResponse, 0, len(requests))}
	for _, request := range requests {
		result, err := Point(snapshot, request.Key, request.ValidAt, request.RecordedAt)
		response := PointResponse{ID: request.ID, Result: result}
		if err != nil {
			response.Error = err.Error()
			report.Failed++
		} else {
			report.Succeeded++
			report.Candidates += result.Candidates
		}
		report.Responses = append(report.Responses, response)
	}
	return report, nil
}

type BatchComparison struct {
	Indexed    BatchReport `json:"indexed"`
	Reference  BatchReport `json:"reference"`
	Equivalent bool        `json:"equivalent"`
	Mismatched []string    `json:"mismatched,omitempty"`
}

func CompareBatchWithReference(snapshot Snapshot, requests []PointRequest) (BatchComparison, error) {
	indexed, err := BatchPoints(snapshot, requests)
	if err != nil {
		return BatchComparison{}, err
	}
	reference := BatchReport{Sequence: snapshot.Sequence, Requests: len(requests), Responses: make([]PointResponse, 0, len(requests))}
	for _, request := range requests {
		result, resultErr := PointReference(snapshot.Rows, snapshot.Ledger, snapshot.Sequence, request.Key, request.ValidAt, request.RecordedAt)
		response := PointResponse{ID: request.ID, Result: result}
		if resultErr != nil {
			response.Error = resultErr.Error()
			reference.Failed++
		} else {
			reference.Succeeded++
			reference.Candidates += result.Candidates
		}
		reference.Responses = append(reference.Responses, response)
	}
	comparison := BatchComparison{Indexed: indexed, Reference: reference}
	for idx := range indexed.Responses {
		left, right := indexed.Responses[idx], reference.Responses[idx]
		if left.Error != right.Error || !sameResult(left.Result, right.Result) || left.Result.AuditRoot != right.Result.AuditRoot {
			comparison.Mismatched = append(comparison.Mismatched, left.ID)
		}
	}
	sort.Strings(comparison.Mismatched)
	comparison.Equivalent = len(comparison.Mismatched) == 0
	return comparison, nil
}
