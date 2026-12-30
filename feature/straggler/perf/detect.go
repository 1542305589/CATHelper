package perf

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/clustering"
)

const (
	detectDefaultBandLow         = 0.7
	detectDefaultBandHigh        = 1.3
	detectDefaultZScoreThreshold = -2.0
	detectDefaultMedianRatio     = 0.90
	detectKMeansK2SizeRatio      = 2
)

// DetectionOptions configures low-direction performance anomaly detection.
type DetectionOptions struct {
	BandLow              float64
	BandHigh             float64
	ZScoreThreshold      float64
	MedianRatioThreshold float64
}

func (o DetectionOptions) normalized() DetectionOptions {
	if o.BandLow <= 0 || o.BandLow >= 1 {
		o.BandLow = detectDefaultBandLow
	}
	if o.BandHigh <= 1 || o.BandHigh <= o.BandLow {
		o.BandHigh = detectDefaultBandHigh
	}
	if o.ZScoreThreshold >= 0 {
		o.ZScoreThreshold = detectDefaultZScoreThreshold
	}
	if o.MedianRatioThreshold <= 0 || o.MedianRatioThreshold >= 1 {
		o.MedianRatioThreshold = detectDefaultMedianRatio
	}
	return o
}

type DetectionThresholds struct {
	Direction         string  `json:"direction"`
	BandLow           float64 `json:"band_low"`
	BandHigh          float64 `json:"band_high"`
	ZScore            float64 `json:"zscore"`
	MedianRatio       float64 `json:"median_ratio"`
	KMeansK2SizeRatio int     `json:"kmeans_k2_size_ratio"`
}

type DetectSample struct {
	Label           string  `json:"label"`
	Node            string  `json:"node"`
	Device          int     `json:"device"`
	PeerNode        string  `json:"peer_node,omitempty"`
	PeerDevice      int     `json:"peer_device,omitempty"`
	Value           float64 `json:"value"`
	MedianRatio     float64 `json:"median_ratio"`
	ZScore          float64 `json:"zscore"`
	FlagKMeansElbow bool    `json:"flag_kmeans_elbow"`
	FlagKMeansK2    bool    `json:"flag_kmeans_k2"`
	FlagZScore      bool    `json:"flag_zscore"`
	FlagMedianRatio bool    `json:"flag_median_ratio"`
	Votes           int     `json:"votes"`
	Anomaly         bool    `json:"anomaly"`
	Severity        string  `json:"severity,omitempty"`
}

type DetectMetric struct {
	ID                string         `json:"id"`
	Operator          string         `json:"operator"`
	Component         string         `json:"component"`
	Category          string         `json:"category"`
	Unit              string         `json:"unit"`
	Count             int            `json:"count"`
	Mean              float64        `json:"mean"`
	Median            float64        `json:"median"`
	Min               float64        `json:"min"`
	Max               float64        `json:"max"`
	StdDev            float64        `json:"stddev"`
	KMeansElbowCount  int            `json:"kmeans_elbow_count"`
	KMeansK2Count     int            `json:"kmeans_k2_count"`
	ZScoreCount       int            `json:"zscore_count"`
	MedianRatioCount  int            `json:"median_ratio_count"`
	CombinedAnomalies int            `json:"combined_anomalies"`
	SingleMethodHits  int            `json:"single_method_hits"`
	MaxVotes          int            `json:"max_votes"`
	Samples           []DetectSample `json:"samples"`
}

type DetectResult struct {
	RunID             string              `json:"run_id"`
	Business          string              `json:"business"`
	StartedAt         time.Time           `json:"started_at"`
	FinishedAt        time.Time           `json:"finished_at"`
	Direction         string              `json:"direction"`
	TotalMetrics      int                 `json:"total_metrics"`
	TotalSamples      int                 `json:"total_samples"`
	CombinedAnomalies int                 `json:"combined_anomalies"`
	SingleMethodHits  int                 `json:"single_method_hits"`
	AnomalyMetrics    int                 `json:"anomaly_metrics"`
	Thresholds        DetectionThresholds `json:"thresholds"`
	Metrics           []DetectMetric      `json:"metrics"`
}

type detectSampleInput struct {
	label      string
	node       string
	device     int
	peerNode   string
	peerDevice int
	value      float64
}

func detectSampleLabel(n NodeResult, t TestResult) string {
	host := nodeHost(n.Node)
	if t.Device < 0 {
		return host
	}
	switch t.ID {
	case "d2d_cross":
		if t.PeerDevice >= 0 {
			return fmt.Sprintf("%s/dev%d→%d", host, t.Device, t.PeerDevice)
		}
	case "hccs_cross", "roce":
		if t.PeerNode != "" && t.PeerDevice >= 0 {
			return fmt.Sprintf("%s/dev%d→%s/dev%d", host, t.Device, nodeHost(t.PeerNode), t.PeerDevice)
		}
	}
	return fmt.Sprintf("%s/dev%d", host, t.Device)
}

func detectSamplesForRound(round *Round) map[string][]detectSampleInput {
	out := map[string][]detectSampleInput{}
	add := func(id string, n NodeResult, t TestResult, val float64) {
		out[id] = append(out[id], detectSampleInput{
			label:      detectSampleLabel(n, t),
			node:       nodeHost(n.Node),
			device:     t.Device,
			peerNode:   nodeHost(t.PeerNode),
			peerDevice: t.PeerDevice,
			value:      val,
		})
	}
	for _, n := range round.Nodes {
		for _, t := range n.Tests {
			if t.Status != "ok" {
				continue
			}
			switch t.ID {
			case "d2d_cross", "hccs_cross":
				if t.Value > 0 {
					add(t.ID, n, t, t.Value)
				}
				if t.BidirectionalGBps > 0 {
					add(t.ID+"_bidir", n, t, t.BidirectionalGBps)
				}
			default:
				if t.Value > 0 {
					add(t.ID, n, t, t.Value)
				}
			}
		}
	}
	return out
}

func detectLowDirectionIndexes(values []float64, low, high float64, k int) map[int]bool {
	res := map[int]bool{}
	_, anomalies, _ := clustering.DetectMajorBandDetailed(values, low, high, k)
	for _, a := range anomalies {
		// Only small/low values are anomalies for performance metrics.
		if a.Value < a.Center {
			res[a.Index] = true
		}
	}
	return res
}

func detectMetric(s Summary, inputs []detectSampleInput, opts DetectionOptions) DetectMetric {
	values := make([]float64, len(inputs))
	sum := 0.0
	for i, in := range inputs {
		values[i] = in.value
		sum += in.value
	}
	n := len(values)
	mean := 0.0
	if n > 0 {
		mean = sum / float64(n)
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	median := medianSorted(sorted)
	minV, maxV := 0.0, 0.0
	if n > 0 {
		minV, maxV = sorted[0], sorted[n-1]
	}
	var sq float64
	for _, v := range values {
		d := v - mean
		sq += d * d
	}
	std := 0.0
	if n > 0 {
		std = math.Sqrt(sq / float64(n))
	}

	elbowFlags := detectLowDirectionIndexes(values, opts.BandLow, opts.BandHigh, 0)
	k2Flags := detectLowDirectionIndexes(values, opts.BandLow, opts.BandHigh, 2)

	m := DetectMetric{
		ID: s.ID, Operator: s.Name, Component: s.Component,
		Category: s.Category, Unit: s.Unit, Count: n,
		Mean: round3(mean), Median: round3(median), Min: round3(minV), Max: round3(maxV), StdDev: round3(std),
		Samples: make([]DetectSample, 0, n),
	}
	for i, in := range inputs {
		v := in.value
		z := 0.0
		if std > 1e-9 {
			z = (v - mean) / std
		}
		ratio := 0.0
		if median > 0 {
			ratio = v / median
		}
		flagElbow := elbowFlags[i]
		flagK2 := k2Flags[i]
		flagZ := z <= opts.ZScoreThreshold
		flagRatio := median > 0 && ratio < opts.MedianRatioThreshold
		votes := 0
		if flagElbow {
			votes++
			m.KMeansElbowCount++
		}
		if flagK2 {
			votes++
			m.KMeansK2Count++
		}
		if flagZ {
			votes++
			m.ZScoreCount++
		}
		if flagRatio {
			votes++
			m.MedianRatioCount++
		}
		anomaly := votes >= 2
		severity := ""
		switch {
		case votes >= 3:
			severity = "high"
		case votes == 2:
			severity = "medium"
		case votes == 1:
			severity = "low"
		}
		if anomaly {
			m.CombinedAnomalies++
		} else if votes == 1 {
			m.SingleMethodHits++
		}
		if votes > m.MaxVotes {
			m.MaxVotes = votes
		}
		m.Samples = append(m.Samples, DetectSample{
			Label: in.label, Node: in.node, Device: in.device,
			PeerNode: in.peerNode, PeerDevice: in.peerDevice,
			Value: v, MedianRatio: round3(ratio), ZScore: round3(z),
			FlagKMeansElbow: flagElbow, FlagKMeansK2: flagK2,
			FlagZScore: flagZ, FlagMedianRatio: flagRatio,
			Votes: votes, Anomaly: anomaly, Severity: severity,
		})
	}
	sort.SliceStable(m.Samples, func(i, j int) bool {
		if m.Samples[i].Anomaly != m.Samples[j].Anomaly {
			return m.Samples[i].Anomaly
		}
		if m.Samples[i].Votes != m.Samples[j].Votes {
			return m.Samples[i].Votes > m.Samples[j].Votes
		}
		if m.Samples[i].Value != m.Samples[j].Value {
			return m.Samples[i].Value < m.Samples[j].Value
		}
		return m.Samples[i].Label < m.Samples[j].Label
	})
	return m
}

// DetectRound analyzes each performance metric in the low/slower direction using
// kmeans elbow K, kmeans K=2, Z-Score, and relative-to-median ratio.
func DetectRound(round *Round, opts DetectionOptions) DetectResult {
	opts = opts.normalized()
	out := DetectResult{
		Direction: "low",
		Thresholds: DetectionThresholds{
			Direction: "low", BandLow: opts.BandLow, BandHigh: opts.BandHigh,
			ZScore: opts.ZScoreThreshold, MedianRatio: opts.MedianRatioThreshold,
			KMeansK2SizeRatio: detectKMeansK2SizeRatio,
		},
		Metrics: make([]DetectMetric, 0),
	}
	if round == nil {
		return out
	}
	out.RunID = round.ID
	out.Business = round.Business
	out.StartedAt = round.StartedAt
	out.FinishedAt = round.FinishedAt
	samplesByID := detectSamplesForRound(round)
	for _, s := range Summarize(round) {
		inputs := samplesByID[s.ID]
		if len(inputs) == 0 {
			continue
		}
		m := detectMetric(s, inputs, opts)
		out.Metrics = append(out.Metrics, m)
		out.TotalMetrics++
		out.TotalSamples += m.Count
		out.CombinedAnomalies += m.CombinedAnomalies
		out.SingleMethodHits += m.SingleMethodHits
		if m.CombinedAnomalies > 0 {
			out.AnomalyMetrics++
		}
	}
	return out
}
