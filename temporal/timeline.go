package temporal

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Partition returns disjoint atomic intervals induced by all finite endpoints.
// Infinite tails are retained when any input has one. This is useful for slow
// reference comparisons because every input interval has constant membership
// within one returned segment.
func Partition(intervals []Interval) ([]Interval, error) {
	if len(intervals) == 0 {
		return nil, nil
	}
	points := make(map[int64]struct{})
	hasInfinity := false
	for idx, interval := range intervals {
		if err := interval.Validate(); err != nil {
			return nil, fmt.Errorf("interval %d: %w", idx, err)
		}
		points[interval.From] = struct{}{}
		if interval.To.Infinite {
			hasInfinity = true
		} else {
			points[interval.To.Value] = struct{}{}
		}
	}
	ordered := make([]int64, 0, len(points))
	for point := range points {
		ordered = append(ordered, point)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	if len(ordered) == 0 {
		return nil, nil
	}
	segments := make([]Interval, 0, len(ordered))
	for idx := 0; idx+1 < len(ordered); idx++ {
		candidate := MustInterval(ordered[idx], Finite(ordered[idx+1]))
		if coveredByAny(candidate.From, intervals) {
			segments = append(segments, candidate)
		}
	}
	if hasInfinity {
		last := ordered[len(ordered)-1]
		if coveredByAny(last, intervals) {
			segments = append(segments, MustInterval(last, Infinity()))
		}
	}
	return segments, nil
}

func coveredByAny(point int64, intervals []Interval) bool {
	for _, interval := range intervals {
		if interval.Contains(point) {
			return true
		}
	}
	return false
}

// Normalize merges overlapping or adjacent intervals. It does not attach any
// value semantics; callers must group by value before using it for rows.
func Normalize(intervals []Interval) ([]Interval, error) {
	copyIntervals := append([]Interval(nil), intervals...)
	for idx, interval := range copyIntervals {
		if err := interval.Validate(); err != nil {
			return nil, fmt.Errorf("interval %d: %w", idx, err)
		}
	}
	sort.Slice(copyIntervals, func(i, j int) bool {
		if copyIntervals[i].From != copyIntervals[j].From {
			return copyIntervals[i].From < copyIntervals[j].From
		}
		return copyIntervals[i].To.Compare(copyIntervals[j].To) < 0
	})
	var out []Interval
	for _, interval := range copyIntervals {
		if len(out) == 0 {
			out = append(out, interval)
			continue
		}
		last := &out[len(out)-1]
		if merged, ok := last.UnionAdjacent(interval); ok {
			*last = merged
		} else {
			out = append(out, interval)
		}
	}
	return out, nil
}

// Complement returns the gaps in universe that are not covered by intervals.
func Complement(universe Interval, intervals []Interval) ([]Interval, error) {
	if err := universe.Validate(); err != nil {
		return nil, err
	}
	var clipped []Interval
	for _, interval := range intervals {
		if intersection, ok := universe.Intersection(interval); ok {
			clipped = append(clipped, intersection)
		}
	}
	normalized, err := Normalize(clipped)
	if err != nil {
		return nil, err
	}
	remaining := []Interval{universe}
	for _, interval := range normalized {
		var next []Interval
		for _, candidate := range remaining {
			next = append(next, candidate.Subtract(interval)...)
		}
		remaining = next
	}
	return remaining, nil
}

// Coverage returns normalized coverage, gaps, and overlaps. Overlaps are
// reported as the exact pairwise intersections so an independent verifier can
// identify ambiguous portions rather than only returning a boolean.
type Coverage struct {
	Covered  []Interval `json:"covered"`
	Gaps     []Interval `json:"gaps"`
	Overlaps []Interval `json:"overlaps"`
}

func AnalyzeCoverage(universe Interval, intervals []Interval) (Coverage, error) {
	covered, err := Normalize(intervals)
	if err != nil {
		return Coverage{}, err
	}
	gaps, err := Complement(universe, intervals)
	if err != nil {
		return Coverage{}, err
	}
	var overlaps []Interval
	for left := range intervals {
		for right := left + 1; right < len(intervals); right++ {
			if intersection, ok := intervals[left].Intersection(intervals[right]); ok {
				overlaps = append(overlaps, intersection)
			}
		}
	}
	overlaps, err = Normalize(overlaps)
	if err != nil {
		return Coverage{}, err
	}
	return Coverage{Covered: covered, Gaps: gaps, Overlaps: overlaps}, nil
}

func ParseBound(text string) (Bound, error) {
	trimmed := strings.TrimSpace(strings.ToLower(text))
	switch trimmed {
	case "+inf", "inf", "infinity", "":
		return Infinity(), nil
	default:
		value, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return Bound{}, fmt.Errorf("parse bound %q: %w", text, err)
		}
		return Finite(value), nil
	}
}

func ParseInterval(text string) (Interval, error) {
	trimmed := strings.TrimSpace(text)
	if len(trimmed) < 5 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ')' {
		return Interval{}, fmt.Errorf("interval %q must use [from,to)", text)
	}
	parts := strings.Split(trimmed[1:len(trimmed)-1], ",")
	if len(parts) != 2 {
		return Interval{}, fmt.Errorf("interval %q must contain one comma", text)
	}
	from, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	if err != nil {
		return Interval{}, fmt.Errorf("parse interval start: %w", err)
	}
	to, err := ParseBound(parts[1])
	if err != nil {
		return Interval{}, err
	}
	return NewInterval(from, to)
}

// SamplePoints produces boundary-sensitive points for independent checking.
// It avoids overflow at MinInt64 and MaxInt64.
func SamplePoints(intervals []Interval) []int64 {
	seen := make(map[int64]struct{})
	for _, interval := range intervals {
		seen[interval.From] = struct{}{}
		if interval.From > -1<<63 {
			seen[interval.From-1] = struct{}{}
		}
		if interval.From < 1<<63-1 {
			seen[interval.From+1] = struct{}{}
		}
		if !interval.To.Infinite {
			seen[interval.To.Value] = struct{}{}
			if interval.To.Value > -1<<63 {
				seen[interval.To.Value-1] = struct{}{}
			}
		}
	}
	out := make([]int64, 0, len(seen))
	for point := range seen {
		out = append(out, point)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
