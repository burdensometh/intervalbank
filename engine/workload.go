package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"intervalbank/audit"
	"intervalbank/index"
	"intervalbank/query"
	"intervalbank/temporal"
	"intervalbank/write"
)

type WorkloadConfig struct {
	Keys       int `json:"keys"`
	Revisions  int `json:"revisions"`
	Queries    int `json:"queries"`
	ValidWidth int `json:"valid_width"`
}

func (c WorkloadConfig) Normalize() (WorkloadConfig, error) {
	if c.Keys == 0 {
		c.Keys = 100
	}
	if c.Revisions == 0 {
		c.Revisions = 20
	}
	if c.Queries == 0 {
		c.Queries = 1000
	}
	if c.ValidWidth == 0 {
		c.ValidWidth = 1000
	}
	if c.Keys < 1 || c.Keys > 10000 || c.Revisions < 1 || c.Revisions > 1000 || c.Queries < 1 || c.Queries > 1000000 || c.ValidWidth < 2 {
		return WorkloadConfig{}, fmt.Errorf("workload values are outside safe bounds")
	}
	return c, nil
}

type WorkloadReport struct {
	Config              WorkloadConfig `json:"config"`
	Rows                int            `json:"rows"`
	IndexedDurationNS   int64          `json:"indexed_duration_ns"`
	ReferenceDurationNS int64          `json:"reference_duration_ns"`
	IndexedCandidates   int            `json:"indexed_candidates"`
	ReferenceScanned    int            `json:"reference_scanned"`
	IndexedChecksum     string         `json:"indexed_checksum"`
	ReferenceChecksum   string         `json:"reference_checksum"`
	Equivalent          bool           `json:"equivalent"`
}

// RunRepresentativeWorkload builds a deterministic sparse-history fixture in
// memory and evaluates the same point stream through the index and exhaustive
// reference. Timing is informational; checksums and scanned/candidate counts
// are the correctness and complexity evidence.
func RunRepresentativeWorkload(config WorkloadConfig) (WorkloadReport, error) {
	config, err := config.Normalize()
	if err != nil {
		return WorkloadReport{}, err
	}
	rows, sequence, err := buildWorkloadRows(config)
	if err != nil {
		return WorkloadReport{}, err
	}
	idx, err := index.Build(rows, sequence)
	if err != nil {
		return WorkloadReport{}, err
	}
	snapshot := query.Snapshot{Rows: rows, Index: idx, Ledger: audit.NewLedger(), Sequence: sequence}
	type point struct {
		key, valid, recorded int64
	}
	points := make([]point, config.Queries)
	for n := range points {
		points[n] = point{
			key:      int64((n*7919 + 17) % config.Keys),
			valid:    int64((n*104729 + 31) % config.ValidWidth),
			recorded: int64(sequence + 10),
		}
	}
	report := WorkloadReport{Config: config, Rows: len(rows), ReferenceScanned: len(rows) * len(points)}
	indexedHash := sha256.New()
	start := time.Now()
	for _, point := range points {
		key := fmt.Sprintf("key/%06d", point.key)
		result, err := query.Point(snapshot, key, point.valid, point.recorded)
		if err != nil {
			return WorkloadReport{}, err
		}
		report.IndexedCandidates += result.Candidates
		writeResultDigest(indexedHash, result)
	}
	report.IndexedDurationNS = time.Since(start).Nanoseconds()
	referenceHash := sha256.New()
	start = time.Now()
	for _, point := range points {
		key := fmt.Sprintf("key/%06d", point.key)
		result, err := query.PointReference(rows, snapshot.Ledger, sequence, key, point.valid, point.recorded)
		if err != nil {
			return WorkloadReport{}, err
		}
		writeResultDigest(referenceHash, result)
	}
	report.ReferenceDurationNS = time.Since(start).Nanoseconds()
	report.IndexedChecksum = hex.EncodeToString(indexedHash.Sum(nil))
	report.ReferenceChecksum = hex.EncodeToString(referenceHash.Sum(nil))
	report.Equivalent = report.IndexedChecksum == report.ReferenceChecksum
	return report, nil
}

func buildWorkloadRows(config WorkloadConfig) ([]temporal.Row, uint64, error) {
	var rows []temporal.Row
	sequence := uint64(0)
	for keyIndex := 0; keyIndex < config.Keys; keyIndex++ {
		key := fmt.Sprintf("key/%06d", keyIndex)
		sequence++
		seed, err := write.NewCorrection(key, 0, temporal.Finite(int64(config.ValidWidth)), json.RawMessage(fmt.Sprintf(`{"revision":0,"key":%d}`, keyIndex)), "workload-seed")
		if err != nil {
			return nil, 0, err
		}
		plan, err := write.PlanCorrection(rows, seed, int64(sequence), sequence, fmt.Sprintf("w%08d", sequence), fmt.Sprintf("r%08d", sequence))
		if err != nil {
			return nil, 0, err
		}
		rows, err = write.Apply(rows, plan)
		if err != nil {
			return nil, 0, err
		}
		for revision := 1; revision <= config.Revisions; revision++ {
			sequence++
			width := config.ValidWidth / (config.Revisions + 1)
			if width < 1 {
				width = 1
			}
			from := (revision * width) % config.ValidWidth
			to := from + width
			if to > config.ValidWidth {
				to = config.ValidWidth
			}
			if to <= from {
				to = from + 1
			}
			correction, err := write.NewCorrection(key, int64(from), temporal.Finite(int64(to)), json.RawMessage(fmt.Sprintf(`{"revision":%d,"key":%d}`, revision, keyIndex)), "workload-revision")
			if err != nil {
				return nil, 0, err
			}
			plan, err := write.PlanCorrection(rows, correction, int64(sequence), sequence, fmt.Sprintf("w%08d", sequence), fmt.Sprintf("r%08d", sequence))
			if err != nil {
				return nil, 0, err
			}
			rows, err = write.Apply(rows, plan)
			if err != nil {
				return nil, 0, err
			}
		}
	}
	return rows, sequence, nil
}

func writeResultDigest(hash interface{ Write([]byte) (int, error) }, result query.Result) {
	if result.Row == nil {
		hash.Write([]byte("missing\n"))
		return
	}
	hash.Write([]byte(result.Row.Key))
	hash.Write([]byte{0})
	hash.Write(result.Row.Value.Raw)
	if result.Row.Tombstone {
		hash.Write([]byte("\x00deleted"))
	}
	hash.Write([]byte{'\n'})
}
