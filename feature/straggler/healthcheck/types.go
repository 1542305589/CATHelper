// Package healthcheck holds the shared CATMonitor health-check result shape
// exchanged between host daemons and the center.
package healthcheck

import "time"

// Deduction is one CATMonitor health-score deduction.
type Deduction struct {
	Rule    string  `json:"rule"`
	Penalty float64 `json:"penalty"`
}

// ComponentScore is one component's score and deductions.
type ComponentScore struct {
	Score      int         `json:"score"`
	Max        int         `json:"max"`
	Deductions []Deduction `json:"deductions,omitempty"`
}

// MissingComponent explains why a component produced no metrics.
type MissingComponent struct {
	Component string `json:"component"`
	Reason    string `json:"reason"`
}

// Score is CATMonitor's HealthScore payload (also the output of
// `catmonitor health -o json`).
type Score struct {
	Score             int                       `json:"score"`
	Grade             string                    `json:"grade"`
	ServerType        string                    `json:"server_type"`
	Components        map[string]ComponentScore `json:"components"`
	MissingComponents []MissingComponent        `json:"missing_components,omitempty"`
	Timestamp         time.Time                 `json:"timestamp"`
}

// CollectorInfo mirrors one collector entry from CATMonitor's snapshot.json.
type CollectorInfo struct {
	Name      string `json:"name"`
	Component string `json:"component"`
	Priority  string `json:"priority,omitempty"`
	Interval  string `json:"interval,omitempty"`
	Enabled   bool   `json:"enabled"`
	Status    string `json:"status,omitempty"`
	LastError string `json:"last_error,omitempty"`
}

// Result is the host daemon -> center health-check response.
type Result struct {
	Available         bool                      `json:"available"`
	Source            string                    `json:"source,omitempty"` // snapshot | binary
	Stale             bool                      `json:"stale,omitempty"`
	SnapshotPath      string                    `json:"snapshot_path,omitempty"`
	Timestamp         time.Time                 `json:"timestamp,omitempty"`
	AgeSec            float64                   `json:"age_sec,omitempty"`
	Score             int                       `json:"score,omitempty"`
	Grade             string                    `json:"grade,omitempty"`
	ServerType        string                    `json:"server_type,omitempty"`
	Components        map[string]ComponentScore `json:"components,omitempty"`
	MissingComponents []MissingComponent        `json:"missing_components,omitempty"`
	Collectors        []CollectorInfo           `json:"collectors,omitempty"`
	Error             string                    `json:"error,omitempty"`
	FetchedAt         time.Time                 `json:"fetched_at,omitempty"`
}

// ApplyScore copies CATMonitor's HealthScore fields into Result.
func (r *Result) ApplyScore(s Score) {
	r.Score = s.Score
	r.Grade = s.Grade
	r.ServerType = s.ServerType
	r.Components = s.Components
	r.MissingComponents = s.MissingComponents
	r.Timestamp = s.Timestamp
}

// Valid reports whether a parsed score has recognizable health data.
func (s Score) Valid() bool {
	return s.Grade != "" || s.Score != 0 || len(s.Components) > 0
}
