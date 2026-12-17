package center

import (
	"math"
	"sort"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/clustering"
)

// kpiBandAnomaly is one device value outside every major-baseline band.
type kpiBandAnomaly struct {
	Device        int
	Value         float64
	Center        float64 // nearest baseline cluster center (by ratio distance)
	Ratio         float64 // Value / Center
	BaselineCount int     // number of major baselines
}

// DetectMajorBand maps device values onto the shared clustering.DetectMajorBand
// primitive. The clustering implementation owns the elbow-K / kmeans++ /
// 0.7-1.3 band policy so the center and any other caller cannot drift.
func DetectMajorBand(values map[int]float64) ([]float64, []kpiBandAnomaly) {
	return DetectMajorBandWithBand(values, DefaultKPIBandLow, DefaultKPIBandHigh)
}

// DetectMajorBandWithBand is the configurable-band form with automatic elbow K.
func DetectMajorBandWithBand(values map[int]float64, low, high float64) ([]float64, []kpiBandAnomaly) {
	return DetectMajorBandWithK(values, low, high, 0)
}

// kpiClusterPoint is one device's value in a kmeans cluster; the UI renders
// values and highlights the anomalous device.
type kpiClusterPoint struct {
	Device int     `json:"device"`
	Value  float64 `json:"value"`
}

// DetectMajorBandWithK is the configurable-band/manual-K form used by the
// center's per-business KPI detector. k <= 0 means elbow-method automatic K.
func DetectMajorBandWithK(values map[int]float64, low, high float64, k int) ([]float64, []kpiBandAnomaly) {
	baselines, anomalies, _ := DetectMajorBandDetailed(values, low, high, k)
	return baselines, anomalies
}

// DetectMajorBandDetailed is DetectMajorBandWithK plus the per-cluster device
// assignment for anomaly display.
func DetectMajorBandDetailed(values map[int]float64, low, high float64, k int) ([]float64, []kpiBandAnomaly, [][]kpiClusterPoint) {
	if len(values) < kpiSpaceMinDevices {
		return nil, nil, nil
	}
	devices := make([]int, 0, len(values))
	for device := range values {
		devices = append(devices, device)
	}
	sort.Ints(devices)
	raw := make([]float64, len(devices))
	for i, device := range devices {
		raw[i] = values[device]
	}
	baselines, results, rawClusters := clustering.DetectMajorBandDetailed(raw, low, high, k)
	clusters := make([][]kpiClusterPoint, 0, len(rawClusters))
	for _, cl := range rawClusters {
		pts := make([]kpiClusterPoint, 0, len(cl))
		for _, p := range cl {
			pts = append(pts, kpiClusterPoint{Device: devices[p.Index], Value: p.Value})
		}
		sort.Slice(pts, func(i, j int) bool {
			if pts[i].Value != pts[j].Value {
				return pts[i].Value < pts[j].Value
			}
			return pts[i].Device < pts[j].Device
		})
		if len(pts) > 0 {
			clusters = append(clusters, pts)
		}
	}
	clusterMean := func(pts []kpiClusterPoint) float64 {
		var sum float64
		for _, p := range pts {
			sum += p.Value
		}
		if len(pts) == 0 {
			return 0
		}
		return sum / float64(len(pts))
	}
	sort.Slice(clusters, func(i, j int) bool {
		mi, mj := clusterMean(clusters[i]), clusterMean(clusters[j])
		if mi != mj {
			return mi < mj
		}
		return clusters[i][0].Device < clusters[j][0].Device
	})

	if len(results) == 0 {
		return baselines, nil, clusters
	}
	anomalies := make([]kpiBandAnomaly, 0, len(results))
	for _, r := range results {
		anomalies = append(anomalies, kpiBandAnomaly{
			Device:        devices[r.Index],
			Value:         r.Value,
			Center:        r.Center,
			Ratio:         r.Ratio,
			BaselineCount: len(baselines),
		})
	}
	return baselines, anomalies, clusters
}

// nearestKPIBaseline mirrors clustering's nearest-baseline selection (ratio
// distance |value/center-1|) for debug rows of non-anomalous devices.
func nearestKPIBaseline(value float64, baselines []float64) (center, ratio float64) {
	bestDist := math.Inf(1)
	for _, c := range baselines {
		if c <= 0 {
			continue
		}
		if dist := math.Abs(value/c - 1); dist < bestDist {
			bestDist = dist
			center = c
		}
	}
	if center <= 0 {
		return 0, 0
	}
	return center, value / center
}
