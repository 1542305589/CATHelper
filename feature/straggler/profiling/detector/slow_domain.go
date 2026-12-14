package detector

import (
	"sort"
	"strconv"
	"strings"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/clustering"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/config"
)

// ---------------------------------------------------------------------------
// Slow-domain detection by bandwidth clustering
//
// The dataparse backfill pass writes per-(opType,count) bandwidths into the CSV
// as dynamic columns "<domain>_<opType>_<count>". For each collective parallel
// domain and each opType, we:
//  1. take, per group, the entry with the largest count as its representative
//     (a larger count reflects the true bandwidth better);
//  2. take the max of those representative counts and keep only the groups
//     whose count is within -50% of that max (count >= max*0.5);
//  3. cluster the remaining representative bandwidths with the shared kmeans
//     recursive detector (min direction: lower bandwidth is slower), using
//     CommThreshold as the threshold (default 1.3);
//  4. a group is reported only when it is anomalous on EVERY opType of the
//     domain; its reported degradation is the largest across those opTypes.
// ---------------------------------------------------------------------------

// bwEntry is one group's (opType × count) bandwidth.
type bwEntry struct {
	opType string
	count  int
	bw     float64
}

// The representative-count floor (config.SlowCommCountFloor, default 10240)
// treats smaller counts as noise even within the -50% window.

// CommGroupBandwidth is one group's representative bandwidth for one opType.
// It is the diagnostic form used by both detection and the text report.
type CommGroupBandwidth struct {
	Group       []int
	GroupKey    string
	OpType      string
	Count       int
	Bandwidth   float64
	Degradation float64 // baseline bandwidth / this bandwidth; >0 only when Flagged
	Flagged     bool    // anomalous for this opType
	Abnormal    bool    // anomalous for every opType (final slow-comm group)
}

// CommDomainBandwidth is the per-domain bandwidth comparison used by the
// detector. Only groups kept by the representative-count filter are included.
type CommDomainBandwidth struct {
	Domain  string
	OpTypes []string
	Groups  []CommGroupBandwidth
}

// AnalyzeCommBandwidth computes the per-domain, per-opType group bandwidth
// comparison used by DetectSlowDomainByBandwidth. It exposes the exact same
// representative selection, count filter and kmeans decision so the report
// cannot show a different metric (e.g. Duration) from the detector.
func AnalyzeCommBandwidth(parallels map[string][][]int, stepData map[string]map[int]float64, ratio float64) []CommDomainBandwidth {
	if ratio <= 0 {
		ratio = 1.3
	}
	domains := make([]string, 0, len(parallels))
	for domain := range parallels {
		domains = append(domains, domain)
	}
	sort.Strings(domains)

	var out []CommDomainBandwidth
	for _, domain := range domains {
		groups := parallels[domain]
		if domain == ppParallelDomainName || domain == "embd" || len(groups) < 2 {
			continue
		}

		groupBWs := make([][]bwEntry, len(groups))
		for i, group := range groups {
			groupBWs[i] = bwSetForGroup(domain, group, stepData)
		}
		opTypes := collectOpTypes(groupBWs)
		if len(opTypes) == 0 {
			continue
		}
		opTypeList := make([]string, 0, len(opTypes))
		for opType := range opTypes {
			opTypeList = append(opTypeList, opType)
		}
		sort.Strings(opTypeList)

		stat := CommDomainBandwidth{Domain: domain, OpTypes: opTypeList}
		for _, opType := range opTypeList {
			// Representative per group: the entry with the largest count.
			type rep struct {
				groupIdx int
				count    int
				bw       float64
			}
			var reps []rep
			for gi, bws := range groupBWs {
				maxC := -1
				var maxBW float64
				for _, e := range bws {
					if e.opType != opType || e.count <= maxC {
						continue
					}
					maxC = e.count
					maxBW = e.bw
				}
				if maxC >= 0 {
					reps = append(reps, rep{groupIdx: gi, count: maxC, bw: maxBW})
				}
			}
			if len(reps) < 2 {
				continue
			}

			maxCount := 0
			for _, r := range reps {
				if r.count > maxCount {
					maxCount = r.count
				}
			}
			half := float64(maxCount) * 0.5
			var kept []rep
			for _, r := range reps {
				if float64(r.count) >= half && r.count > config.SlowCommCountFloor {
					kept = append(kept, r)
				}
			}
			if len(kept) < 2 {
				continue
			}

			bws := make([]float64, len(kept))
			for i, r := range kept {
				bws[i] = r.bw
			}
			flagged := make(map[int]float64)
			for _, r := range clustering.Detect(bws, ratio, false) {
				flagged[kept[r.Index].groupIdx] = 1.0 / r.Ratio
			}
			for _, r := range kept {
				deg := flagged[r.groupIdx]
				stat.Groups = append(stat.Groups, CommGroupBandwidth{
					Group:       append([]int(nil), groups[r.groupIdx]...),
					GroupKey:    commGroupKey(groups[r.groupIdx]),
					OpType:      opType,
					Count:       r.count,
					Bandwidth:   r.bw,
					Degradation: deg,
					Flagged:     deg > 0,
				})
			}
		}

		// A group is a final slow-comm group only when flagged on every opType.
		flaggedCount := make(map[string]int)
		for _, row := range stat.Groups {
			if row.Flagged {
				flaggedCount[row.GroupKey]++
			}
		}
		for i := range stat.Groups {
			stat.Groups[i].Abnormal = flaggedCount[stat.Groups[i].GroupKey] == len(opTypeList)
		}
		if len(stat.Groups) > 0 {
			out = append(out, stat)
		}
	}
	return out
}

func commGroupKey(ranks []int) string {
	sorted := append([]int(nil), ranks...)
	sort.Ints(sorted)
	parts := make([]string, len(sorted))
	for i, rank := range sorted {
		parts[i] = strconv.Itoa(rank)
	}
	return strings.Join(parts, ",")
}

// DetectSlowDomainByBandwidth flags slow communication groups per collective
// parallel domain using the shared kmeans detector. A group must be anomalous
// on every opType to be reported (reusing comm_domain_result).
func DetectSlowDomainByBandwidth(parallels map[string][][]int, stepData map[string]map[int]float64, localResult config.DegradationData) {
	for _, stat := range AnalyzeCommBandwidth(parallels, stepData, config.CommThreshold) {
		best := make(map[string]float64)
		groups := make(map[string][]int)
		for _, row := range stat.Groups {
			if !row.Abnormal {
				continue
			}
			groups[row.GroupKey] = row.Group
			if row.Degradation > best[row.GroupKey] {
				best[row.GroupKey] = row.Degradation
			}
		}
		for key, deg := range best {
			localResult.AddGroup("comm", groups[key], deg)
		}
	}
}

// collectOpTypes returns the distinct op types across all groups of a domain.
func collectOpTypes(groupBWs [][]bwEntry) map[string]bool {
	s := make(map[string]bool)
	for _, bws := range groupBWs {
		for _, e := range bws {
			s[e.opType] = true
		}
	}
	return s
}

// bwSetForGroup collects the bandwidth for every (opType,count) column of one
// domain group. All ranks of a group share the same backfilled bandwidth, so
// the first rank that has the value is used as the representative.
func bwSetForGroup(domain string, group []int, stepData map[string]map[int]float64) []bwEntry {
	prefix := domain + "_"
	var out []bwEntry
	for col, byRank := range stepData {
		opType, count, ok := parseBandwidthCol(prefix, col)
		if !ok {
			continue
		}
		var v float64
		found := false
		for _, r := range group {
			if val, ok := byRank[r]; ok {
				v, found = val, true
				break
			}
		}
		if !found {
			continue
		}
		out = append(out, bwEntry{opType: opType, count: count, bw: v})
	}
	return out
}

// parseBandwidthCol parses a bandwidth column name "<opType>_<count>" (given
// the domain prefix, e.g. "tp_") into its op type and count. It returns false
// for the diagnostic Duration/Count columns and any non-numeric tail.
func parseBandwidthCol(prefix, col string) (string, int, bool) {
	if !strings.HasPrefix(col, prefix) {
		return "", 0, false
	}
	rest := strings.TrimPrefix(col, prefix)
	rest = strings.TrimPrefix(rest, "_")
	idx := strings.LastIndex(rest, "_")
	if idx <= 0 || idx == len(rest)-1 {
		return "", 0, false
	}
	opType := rest[:idx]
	countStr := rest[idx+1:]
	count, err := strconv.Atoi(countStr)
	if err != nil {
		return "", 0, false
	}
	if opType == "Duration" || opType == "Count" {
		return "", 0, false
	}
	return opType, count, true
}
