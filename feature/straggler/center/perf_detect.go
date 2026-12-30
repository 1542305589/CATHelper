package center

import (
	"net/http"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
)

func (c *Center) handlePerfDetect(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c.mu.Lock()
	b := c.biz[name]
	low, high := DefaultKPIBandLow, DefaultKPIBandHigh
	if b != nil {
		low, high = b.NormalizedKPIBand()
	}
	c.mu.Unlock()
	if b == nil {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	round, err := c.loadPerfRound(name, r.URL.Query().Get("id"))
	if err != nil {
		http.Error(w, "no perf result yet", http.StatusNotFound)
		return
	}
	res := perf.DetectRound(round, perf.DetectionOptions{BandLow: low, BandHigh: high})
	writeJSON(w, res)
}
