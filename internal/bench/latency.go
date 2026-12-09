package bench

import (
	"math"
	"slices"
	"time"
)

// Recorder keeps every latency sample of a measurement (docs/PLAN.md §8:
// no sampling, no histogram buckets), so percentiles are exact. It is not
// safe for concurrent use; each benchmark client has its own and they are
// merged at the end.
type Recorder struct {
	samples []time.Duration
}

// Add records one sample.
func (r *Recorder) Add(d time.Duration) { r.samples = append(r.samples, d) }

// Merge appends every sample of o.
func (r *Recorder) Merge(o *Recorder) { r.samples = append(r.samples, o.samples...) }

// Len returns the number of samples.
func (r *Recorder) Len() int { return len(r.samples) }

// Samples returns the samples in the order they were added. The slice is
// shared and must not be modified.
func (r *Recorder) Samples() []time.Duration { return r.samples }

// LatencyStats are exact latency statistics in microseconds.
type LatencyStats struct {
	Count int     `json:"count"`
	Min   float64 `json:"min"`
	Mean  float64 `json:"mean"`
	P50   float64 `json:"p50"`
	P90   float64 `json:"p90"`
	P99   float64 `json:"p99"`
	P999  float64 `json:"p999"`
	Max   float64 `json:"max"`
}

// Stats sorts a copy of the samples and computes exact statistics with the
// nearest-rank percentile: the smallest sample with at least p% of the
// samples at or below it. An empty recorder gives zero stats.
func (r *Recorder) Stats() LatencyStats {
	n := len(r.samples)
	if n == 0 {
		return LatencyStats{}
	}
	s := slices.Clone(r.samples)
	slices.Sort(s)
	var sum float64
	for _, d := range s {
		sum += micros(d)
	}
	return LatencyStats{
		Count: n,
		Min:   micros(s[0]),
		Mean:  sum / float64(n),
		P50:   micros(NearestRank(s, 50)),
		P90:   micros(NearestRank(s, 90)),
		P99:   micros(NearestRank(s, 99)),
		P999:  micros(NearestRank(s, 99.9)),
		Max:   micros(s[n-1]),
	}
}

// NearestRank returns the p-th percentile (0 < p <= 100) of sorted, a
// non-empty sorted slice: the element at rank ceil(p/100 * n). The
// epsilon keeps a rank that is an integer in exact arithmetic (99.9% of
// 1,000 is 999) from rounding up through floating-point error.
func NearestRank[T any](sorted []T, p float64) T {
	k := int(math.Ceil(p*float64(len(sorted))/100 - 1e-9))
	k = min(max(k, 1), len(sorted))
	return sorted[k-1]
}

func micros(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1e3 }

// Distribution summarizes a set of measurements (for example failover
// times in milliseconds) with exact nearest-rank percentiles.
type Distribution struct {
	N      int     `json:"n"`
	Min    float64 `json:"min"`
	Mean   float64 `json:"mean"`
	Median float64 `json:"median"`
	P90    float64 `json:"p90"`
	P99    float64 `json:"p99"`
	Max    float64 `json:"max"`
}

// Distribute computes the distribution of vals (zero for none).
func Distribute(vals []float64) Distribution {
	if len(vals) == 0 {
		return Distribution{}
	}
	s := slices.Clone(vals)
	slices.Sort(s)
	var sum float64
	for _, v := range s {
		sum += v
	}
	return Distribution{N: len(s), Min: s[0], Mean: sum / float64(len(s)), Median: NearestRank(s, 50),
		P90: NearestRank(s, 90), P99: NearestRank(s, 99), Max: s[len(s)-1]}
}
