package clustering

import (
	"math"
	"sort"
)

// MajorBandResult is one value outside every major-baseline band.
type MajorBandResult struct {
	Index  int // index into the caller's original values
	Value  float64
	Center float64 // nearest baseline cluster center (by ratio distance)
	Ratio  float64 // Value / Center
}

// MajorBandPoint is one positive value assigned to a major-band kmeans cluster.
type MajorBandPoint struct {
	Index int // index into the caller's original values
	Value float64
}

// DetectMajorBand implements the KPI multi-baseline space detector:
//
//  1. Values <= 0 are excluded from clustering (they cannot be a baseline and
//     must not produce a ratio-0 anomaly). Fewer than 3 input values or all
//     non-positive -> no detection. Automatic/multi-baseline modes also need
//     fewer than 2 positive values -> no detection; K=2 only needs at least one
//     positive value.
//  2. Z-score standardize, then elbow-method K in [2, min(n,10)] (largest second
//     difference of inertia), kmeans++ init (seed 42) and Lloyd (<=300 rounds).
//  3. Every cluster with the maximum membership is a baseline; tied maxima all
//     count.
//  4. A value is normal when it falls inside [low, high] x any baseline center
//     (closed interval). Otherwise it is anomalous, with Ratio = Value / nearest
//     baseline center (nearest measured by |Value/Center - 1|) and Center =
//     Value / Ratio.
//
// It runs one clustering level only (no recursion). It is additive: the shared
// recursive Detect/Diagnose path used by the profiler is unchanged.
//
// DetectMajorBand is the default [0.7, 1.3] wrapper; callers that expose a
// configurable band use DetectMajorBandWithBand.
func DetectMajorBand(values []float64) ([]float64, []MajorBandResult) {
	return DetectMajorBandWithK(values, 0.7, 1.3, 0)
}

// DetectMajorBandWithBand is DetectMajorBand with configurable normal-band
// bounds and automatic elbow K. Invalid bounds fall back to the default [0.7, 1.3].
func DetectMajorBandWithBand(values []float64, low, high float64) ([]float64, []MajorBandResult) {
	return DetectMajorBandWithK(values, low, high, 0)
}

// DetectMajorBandWithK is DetectMajorBandWithBand with an optional manual K.
// k <= 0 uses the elbow-method automatic K; k > 0 is clamped to [1, len(values)].
func DetectMajorBandWithK(values []float64, low, high float64, k int) ([]float64, []MajorBandResult) {
	baselines, results, _ := DetectMajorBandDetailed(values, low, high, k)
	return baselines, results
}

// DetectMajorBandDetailed is DetectMajorBandWithK plus the per-cluster
// assignment of every positive input value (used for KPI anomaly display).
func DetectMajorBandDetailed(values []float64, low, high float64, k int) ([]float64, []MajorBandResult, [][]MajorBandPoint) {
	if low <= 0 || low >= 1 {
		low = 0.7
	}
	if high <= 1 || high <= low {
		high = 1.3
	}
	if len(values) < 3 {
		return nil, nil, nil
	}
	idx, vals := filterPositive(values)
	if len(vals) == 0 {
		return nil, nil, nil
	}
	z := zscore(vals)
	if k == 2 {
		return detectMajorBandK2(vals, idx, z)
	}
	if len(vals) < 2 {
		return nil, nil, nil
	}
	if k <= 0 {
		k = elbowK(z)
	} else if k > len(vals) {
		k = len(vals)
	}
	clusterIdx := kmeans(z, k)
	clusters := buildMajorBandClusters(idx, vals, clusterIdx)

	maxSize := 0
	centers := make([]float64, len(clusterIdx))
	sizes := make([]int, len(clusterIdx))
	for i, cl := range clusterIdx {
		centers[i] = clusterMean(cl, vals)
		sizes[i] = len(cl)
		if len(cl) > maxSize {
			maxSize = len(cl)
		}
	}
	var baselines []float64
	for i := range clusterIdx {
		if sizes[i] > 0 && sizes[i] == maxSize {
			baselines = append(baselines, centers[i])
		}
	}
	sort.Float64s(baselines)

	var out []MajorBandResult
	for i, value := range vals {
		inside := false
		for _, center := range baselines {
			if center <= 0 {
				continue
			}
			if value >= center*low && value <= center*high {
				inside = true
				break
			}
		}
		if inside {
			continue
		}
		center, ratio := nearestBaseline(value, baselines)
		if center <= 0 {
			continue
		}
		out = append(out, MajorBandResult{
			Index:  idx[i],
			Value:  value,
			Center: center,
			Ratio:  ratio,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return baselines, out, clusters
}

func buildMajorBandClusters(idx []int, vals []float64, clusterIdx [][]int) [][]MajorBandPoint {
	clusters := make([][]MajorBandPoint, 0, len(clusterIdx))
	for _, cl := range clusterIdx {
		pts := make([]MajorBandPoint, 0, len(cl))
		for _, li := range cl {
			pts = append(pts, MajorBandPoint{Index: idx[li], Value: vals[li]})
		}
		if len(pts) > 0 {
			clusters = append(clusters, pts)
		}
	}
	return clusters
}

// detectMajorBandK2 is the explicit K=2 mode: cluster sizes decide the
// anomaly. If kmeans only yields one cluster (e.g. all values identical), no
// anomaly. With two clusters, the smaller cluster is entirely anomalous only
// when the larger/smaller size ratio is at least 2; major-band is not applied.
func detectMajorBandK2(vals []float64, idx []int, z []float64) ([]float64, []MajorBandResult, [][]MajorBandPoint) {
	clusterIdx := kmeans(z, 2)
	clusters := buildMajorBandClusters(idx, vals, clusterIdx)
	nonempty := make([][]int, 0, len(clusterIdx))
	for _, cl := range clusterIdx {
		if len(cl) > 0 {
			nonempty = append(nonempty, cl)
		}
	}
	if len(nonempty) == 0 {
		return nil, nil, clusters
	}
	if len(nonempty) == 1 {
		center := clusterMean(nonempty[0], vals)
		return []float64{center}, nil, clusters
	}
	large, small := nonempty[0], nonempty[1]
	if len(large) < len(small) {
		large, small = small, large
	}
	if len(large) >= 2*len(small) {
		base := clusterMean(large, vals)
		out := make([]MajorBandResult, 0, len(small))
		for _, li := range small {
			out = append(out, MajorBandResult{
				Index:  idx[li],
				Value:  vals[li],
				Center: base,
				Ratio:  vals[li] / base,
			})
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
		return []float64{base}, out, clusters
	}
	centers := []float64{
		clusterMean(nonempty[0], vals),
		clusterMean(nonempty[1], vals),
	}
	sort.Float64s(centers)
	return centers, nil, clusters
}

// nearestBaseline selects the baseline center with the smallest ratio distance
// |value/center - 1| (not absolute |value-center|) and returns value/center.
func nearestBaseline(value float64, baselines []float64) (center, ratio float64) {
	best := 0.0
	bestDist := math.Inf(1)
	for _, c := range baselines {
		if c <= 0 {
			continue
		}
		if dist := math.Abs(value/c - 1); dist < bestDist {
			bestDist = dist
			best = c
		}
	}
	if best <= 0 {
		return 0, 0
	}
	return best, value / best
}
