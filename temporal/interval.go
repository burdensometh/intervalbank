package temporal

import (
	"errors"
	"fmt"
	"math"
)

// Bound is an interval endpoint. Infinite is represented explicitly so no
// caller needs to add one to math.MaxInt64.
type Bound struct {
	Value    int64 `json:"value,omitempty"`
	Infinite bool  `json:"infinite,omitempty"`
}

func Finite(v int64) Bound { return Bound{Value: v} }
func Infinity() Bound      { return Bound{Infinite: true} }

func (b Bound) Compare(other Bound) int {
	if b.Infinite {
		if other.Infinite {
			return 0
		}
		return 1
	}
	if other.Infinite {
		return -1
	}
	if b.Value < other.Value {
		return -1
	}
	if b.Value > other.Value {
		return 1
	}
	return 0
}

func (b Bound) String() string {
	if b.Infinite {
		return "+inf"
	}
	return fmt.Sprintf("%d", b.Value)
}

// Interval is half-open [From, To). From is always finite.
type Interval struct {
	From int64 `json:"from"`
	To   Bound `json:"to"`
}

func NewInterval(from int64, to Bound) (Interval, error) {
	i := Interval{From: from, To: to}
	if err := i.Validate(); err != nil {
		return Interval{}, err
	}
	return i, nil
}

func MustInterval(from int64, to Bound) Interval {
	i, err := NewInterval(from, to)
	if err != nil {
		panic(err)
	}
	return i
}

func (i Interval) Validate() error {
	if !i.To.Infinite && i.To.Value <= i.From {
		return fmt.Errorf("invalid half-open interval [%d,%d)", i.From, i.To.Value)
	}
	return nil
}

func (i Interval) Contains(point int64) bool {
	if point < i.From {
		return false
	}
	return i.To.Infinite || point < i.To.Value
}

func (i Interval) Overlaps(other Interval) bool {
	return lowerBeforeUpper(i.From, other.To) && lowerBeforeUpper(other.From, i.To)
}

func lowerBeforeUpper(lower int64, upper Bound) bool {
	return upper.Infinite || lower < upper.Value
}

func (i Interval) Intersection(other Interval) (Interval, bool) {
	from := i.From
	if other.From > from {
		from = other.From
	}
	to := minBound(i.To, other.To)
	if !to.Infinite && from >= to.Value {
		return Interval{}, false
	}
	return Interval{From: from, To: to}, true
}

func (i Interval) Covers(other Interval) bool {
	return i.From <= other.From && i.To.Compare(other.To) >= 0
}

func (i Interval) Adjacent(other Interval) bool {
	return !i.To.Infinite && i.To.Value == other.From || !other.To.Infinite && other.To.Value == i.From
}

func (i Interval) UnionAdjacent(other Interval) (Interval, bool) {
	if !i.Overlaps(other) && !i.Adjacent(other) {
		return Interval{}, false
	}
	from := i.From
	if other.From < from {
		from = other.From
	}
	return Interval{From: from, To: maxBound(i.To, other.To)}, true
}

// Subtract returns the portions of i not covered by cut, in ascending order.
func (i Interval) Subtract(cut Interval) []Interval {
	intersection, ok := i.Intersection(cut)
	if !ok {
		return []Interval{i}
	}
	var out []Interval
	if i.From < intersection.From {
		out = append(out, Interval{From: i.From, To: Finite(intersection.From)})
	}
	if intersection.To.Compare(i.To) < 0 {
		if intersection.To.Infinite {
			panic("infinite intersection cannot end before source")
		}
		out = append(out, Interval{From: intersection.To.Value, To: i.To})
	}
	return out
}

func (i Interval) String() string { return fmt.Sprintf("[%d,%s)", i.From, i.To.String()) }

func minBound(a, b Bound) Bound {
	if a.Compare(b) <= 0 {
		return a
	}
	return b
}

func maxBound(a, b Bound) Bound {
	if a.Compare(b) >= 0 {
		return a
	}
	return b
}

// InclusiveEndToExclusive converts a v1 inclusive endpoint. MaxInt64 was the
// v1 infinity sentinel and is intentionally not incremented.
func InclusiveEndToExclusive(end int64) Bound {
	if end == math.MaxInt64 {
		return Infinity()
	}
	return Finite(end + 1)
}

func ExclusiveEndToInclusive(end Bound) (int64, error) {
	if end.Infinite {
		return math.MaxInt64, nil
	}
	if end.Value == math.MinInt64 {
		return 0, errors.New("exclusive endpoint underflows inclusive encoding")
	}
	return end.Value - 1, nil
}
