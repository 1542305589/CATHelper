package center

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// kpiSample is one daemon-reported KPI sample: timestamp + device → metric → value.
// CPU samples are intentionally not shipped by the daemon, so Vals is the only data.
type kpiSample struct {
	Ts   int64                         `json:"ts"`
	Vals map[string]map[string]float64 `json:"vals,omitempty"`
}

// kpiReport is the legacy daemon → center POST body for /center/kpi/{business}/{daemon}.
type kpiReport struct {
	Node    string      `json:"node"`
	SentAt  int64       `json:"sent_at,omitempty"`
	Samples []kpiSample `json:"samples"`
}

// kpiAggregateSample is one daemon's window aggregate for one center KPI
// detection cycle. Ts is the center's aligned detection cycle timestamp;
// WindowStart/WindowEnd are daemon-local sample timestamps retained for
// diagnostics only (nodes may have a fixed clock offset from the center).
type kpiAggregateSample struct {
	Business    string
	Daemon      string
	Node        string
	Ts          int64
	WindowSec   int64
	WindowStart int64
	WindowEnd   int64
	SampleCount int
	MetricNames []string
	Vals        map[string]map[string]float64
}

// kpiRow is one stored device sample, returned by latest/history queries.
type kpiRow struct {
	Daemon  string             `json:"daemon"`
	Node    string             `json:"node"`
	Ts      int64              `json:"ts"`
	Device  int                `json:"device"`
	Metrics map[string]float64 `json:"metrics"`
}

// kpiFilter is one node's filter. Devices is the allowlist; FilterAll means every
// device on that node is filtered out. An absent entry means "no filter" (all
// devices allowed).
type kpiFilter struct {
	Node      string `json:"node"`
	Devices   []int  `json:"devices"`
	FilterAll bool   `json:"filter_all,omitempty"`
}

// kpiStore persists KPI time series in SQLite. The full history is kept; latest
// queries are served by a per-(daemon,node,device) MAX(ts) join. Filtering is a
// query-time allowlist stored in kpi_card_filter so changing a filter never
// destroys raw data.
type kpiStore struct {
	db      *sql.DB
	logf    func(format string, args ...any)
	writeMu sync.Mutex // serialize writers; SQLite allows only one writer

	seriesMu    sync.Mutex
	seriesCache map[string]kpiSeriesCacheEntry
}

type kpiSeriesCacheEntry struct {
	at   time.Time
	rows []kpiSeriesRow
}

func newKPIStore(path string, logf func(format string, args ...any)) (*kpiStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir kpi db dir: %w", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open kpi db: %w", err)
	}
	db.SetMaxOpenConns(8)
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA busy_timeout=30000",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA temp_store=MEMORY",
		"PRAGMA cache_size=-65536",
		"PRAGMA mmap_size=268435456",
	} {
		if _, err := db.Exec(pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("%s: %w", pragma, err)
		}
	}
	schema := []string{
		`CREATE TABLE IF NOT EXISTS kpi_samples (
			business TEXT NOT NULL,
			daemon TEXT NOT NULL,
			node TEXT NOT NULL,
			ts INTEGER NOT NULL,
			device INTEGER NOT NULL,
			metrics TEXT NOT NULL,
			received_at INTEGER NOT NULL,
			PRIMARY KEY (business, daemon, ts, device)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_kpi_samples_business_ts ON kpi_samples(business, ts)`,
		`CREATE INDEX IF NOT EXISTS idx_kpi_samples_node_ts ON kpi_samples(business, node, ts)`,
		`CREATE INDEX IF NOT EXISTS idx_kpi_samples_device_ts ON kpi_samples(business, node, device, ts)`,
		`CREATE TABLE IF NOT EXISTS kpi_aggregated_samples (
			business TEXT NOT NULL,
			daemon TEXT NOT NULL,
			node TEXT NOT NULL,
			ts INTEGER NOT NULL,
			device INTEGER NOT NULL,
			metrics TEXT NOT NULL,
			window_sec INTEGER NOT NULL DEFAULT 0,
			window_start INTEGER NOT NULL DEFAULT 0,
			window_end INTEGER NOT NULL DEFAULT 0,
			sample_count INTEGER NOT NULL DEFAULT 0,
			received_at INTEGER NOT NULL,
			PRIMARY KEY (business, daemon, ts, device)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_kpi_agg_business_ts ON kpi_aggregated_samples(business, ts)`,
		`CREATE INDEX IF NOT EXISTS idx_kpi_agg_node_ts ON kpi_aggregated_samples(business, node, ts)`,
		`CREATE INDEX IF NOT EXISTS idx_kpi_agg_device_ts ON kpi_aggregated_samples(business, node, device, ts)`,
		`CREATE TABLE IF NOT EXISTS kpi_device_inventory (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			device INTEGER NOT NULL,
			PRIMARY KEY (business, node, device)
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_process_inventory (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			pid INTEGER NOT NULL,
			comm TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (business, node, pid)
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_process_filter (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			pid INTEGER NOT NULL,
			PRIMARY KEY (business, node, pid)
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_process_filter_all (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			PRIMARY KEY (business, node)
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_meta (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_card_filter (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			device INTEGER NOT NULL,
			PRIMARY KEY (business, node, device)
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_filter_all (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			PRIMARY KEY (business, node)
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_metric_filter (
			business TEXT NOT NULL PRIMARY KEY,
			metrics TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_metric_names (
			business TEXT NOT NULL,
			metric TEXT NOT NULL,
			PRIMARY KEY (business, metric)
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_anomaly (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			device INTEGER NOT NULL,
			ts INTEGER NOT NULL,
			metric TEXT NOT NULL,
			kind TEXT NOT NULL,
			value REAL NOT NULL,
			median REAL NOT NULL,
			mad REAL NOT NULL,
			z REAL NOT NULL,
			center REAL NOT NULL DEFAULT 0,
			ratio REAL NOT NULL DEFAULT 0,
			baseline_count INTEGER NOT NULL DEFAULT 0,
			clusters TEXT NOT NULL DEFAULT '',
			reference_admitted INTEGER NOT NULL DEFAULT 0,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (business, node, device, ts, metric, kind)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_kpi_anomaly_lookup ON kpi_anomaly(business, node, device, ts)`,
		`CREATE TABLE IF NOT EXISTS vllm_metrics_samples (
			business TEXT NOT NULL,
			engine TEXT NOT NULL,
			ts INTEGER NOT NULL,
			ttft REAL NOT NULL,
			tpot REAL NOT NULL,
			reqs REAL NOT NULL,
			running REAL NOT NULL,
			waiting REAL NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (business, engine, ts)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_vllm_metrics_business_ts
			ON vllm_metrics_samples(business, ts)`,
		`CREATE TABLE IF NOT EXISTS kpi_debug_detail (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			ts INTEGER NOT NULL,
			details TEXT NOT NULL,
			PRIMARY KEY (business, node, ts)
		)`,
		`CREATE TABLE IF NOT EXISTS kpi_detect_run (
			business TEXT NOT NULL,
			node TEXT NOT NULL,
			ts INTEGER NOT NULL,
			devices INTEGER NOT NULL,
			anomalies INTEGER NOT NULL,
			flagged INTEGER NOT NULL,
			reference_invalid INTEGER NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (business, node, ts)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_kpi_detect_run_business_ts ON kpi_detect_run(business, ts)`,
	}
	for _, stmt := range schema {
		if _, err := db.Exec(stmt); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("kpi schema: %w", err)
		}
	}
	if err := ensureKPIAnomalyColumns(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := dropKPIrunGlobalShiftColumn(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := ensureKPILoadColumns(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	// Backfill the dynamic metric-name index once for databases created before
	// kpi_metric_names existed. New inserts update the index incrementally.
	var metricNamesMigrated int
	_ = db.QueryRow(`SELECT COUNT(*) FROM kpi_meta WHERE key = 'metric_names_v1'`).Scan(&metricNamesMigrated)
	if metricNamesMigrated == 0 {
		if _, err := db.Exec(`INSERT OR IGNORE INTO kpi_metric_names (business, metric)
			SELECT DISTINCT k.business, j.key
			FROM kpi_samples k, json_each(k.metrics) j
			WHERE j.type IN ('integer', 'real') AND j.key <> ''`); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("kpi metric names migration: %w", err)
		}
		if _, err := db.Exec(`INSERT OR REPLACE INTO kpi_meta (key, value) VALUES ('metric_names_v1', '1')`); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("kpi metric names migration marker: %w", err)
		}
	}
	// Older rows were stored with the raw hostname; annotate them in place with
	// the reporting daemon so two daemons sharing a hostname stay distinct. Run
	// once via kpi_meta to avoid scanning a large history on every startup.
	var migrated int
	_ = db.QueryRow(`SELECT COUNT(*) FROM kpi_meta WHERE key = 'node_annotated_v1'`).Scan(&migrated)
	if migrated == 0 {
		if _, err := db.Exec(`UPDATE kpi_samples
			SET node = node || '(' || daemon || ')'
			WHERE instr(node, '(' || daemon || ')') = 0`); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("kpi node migration: %w", err)
		}
		if _, err := db.Exec(`INSERT OR REPLACE INTO kpi_meta (key, value) VALUES ('node_annotated_v1', '1')`); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("kpi migration marker: %w", err)
		}
	}
	for _, obsolete := range obsoletePythonGCMetricNames {
		if _, err := db.Exec(`DELETE FROM kpi_metric_names WHERE metric = ?`, obsolete); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("kpi obsolete metric cleanup: %w", err)
		}
	}
	return &kpiStore{db: db, logf: logf, seriesCache: make(map[string]kpiSeriesCacheEntry)}, nil
}

func (s *kpiStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// Insert stores every (ts, device) sample for one daemon. Duplicate reports are
// idempotent thanks to INSERT OR REPLACE on the primary key.
func (s *kpiStore) Insert(business, daemon, node string, samples []kpiSample) (int, error) {
	if s == nil || s.db == nil {
		return 0, fmt.Errorf("kpi store disabled")
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO kpi_samples
		(business, daemon, node, ts, device, metrics, received_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return 0, err
	}
	defer stmt.Close()
	metricStmt, err := tx.Prepare(`INSERT OR IGNORE INTO kpi_metric_names (business, metric) VALUES (?, ?)`)
	if err != nil {
		return 0, err
	}
	defer metricStmt.Close()

	now := time.Now().Unix()
	rows := 0
	metricSet := make(map[string]bool)
	for _, sample := range samples {
		if sample.Ts <= 0 || len(sample.Vals) == 0 {
			continue
		}
		for deviceStr, metrics := range sample.Vals {
			device, err := strconv.Atoi(deviceStr)
			if err != nil || device < 0 {
				continue
			}
			raw, err := json.Marshal(metrics)
			if err != nil {
				continue
			}
			if _, err := stmt.Exec(business, daemon, node, sample.Ts, device, string(raw), now); err != nil {
				return rows, err
			}
			for metric := range metrics {
				if metric != "" {
					metricSet[metric] = true
				}
			}
			rows++
		}
	}
	for metric := range metricSet {
		if _, err := metricStmt.Exec(business, metric); err != nil {
			return rows, err
		}
	}
	if err := tx.Commit(); err != nil {
		return rows, err
	}
	s.clearSeriesCache()
	return rows, nil
}

// InsertAggregated stores one daemon's already-aggregated KPI values for one
// center detection cycle. This is the new center storage path: no raw 5s KPI
// points are persisted. Duplicate cycle reports are idempotent.
func (s *kpiStore) InsertAggregated(sample kpiAggregateSample) (int, error) {
	if s == nil || s.db == nil {
		return 0, fmt.Errorf("kpi store disabled")
	}
	if sample.Business == "" || sample.Ts <= 0 || (len(sample.Vals) == 0 && len(sample.MetricNames) == 0) {
		return 0, nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO kpi_aggregated_samples
		(business, daemon, node, ts, device, metrics, window_sec, window_start, window_end, sample_count, received_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return 0, err
	}
	defer stmt.Close()
	metricStmt, err := tx.Prepare(`INSERT OR IGNORE INTO kpi_metric_names (business, metric) VALUES (?, ?)`)
	if err != nil {
		return 0, err
	}
	defer metricStmt.Close()

	now := time.Now().Unix()
	rows := 0
	metricSet := make(map[string]bool)
	for _, metric := range sample.MetricNames {
		if metric != "" {
			metricSet[metric] = true
		}
	}
	for deviceStr, metrics := range sample.Vals {
		device, err := strconv.Atoi(deviceStr)
		if err != nil || device < 0 || len(metrics) == 0 {
			continue
		}
		raw, err := json.Marshal(metrics)
		if err != nil {
			continue
		}
		if _, err := stmt.Exec(sample.Business, sample.Daemon, sample.Node, sample.Ts, device,
			string(raw), sample.WindowSec, sample.WindowStart, sample.WindowEnd, sample.SampleCount, now); err != nil {
			return rows, err
		}
		for metric := range metrics {
			if metric != "" {
				metricSet[metric] = true
			}
		}
		rows++
	}
	for metric := range metricSet {
		if _, err := metricStmt.Exec(sample.Business, metric); err != nil {
			return rows, err
		}
	}
	if err := tx.Commit(); err != nil {
		return rows, err
	}
	s.clearSeriesCache()
	return rows, nil
}

// InsertMetricNames records metric names observed in daemon metadata before
// any aggregate row exists, so the filter API can render/validate options.
func (s *kpiStore) InsertMetricNames(business string, names []string) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("kpi store disabled")
	}
	if business == "" || len(names) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`INSERT OR IGNORE INTO kpi_metric_names (business, metric) VALUES (?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, name := range names {
		if name == "" {
			continue
		}
		if _, err := stmt.Exec(business, name); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ReplaceNodeDevices replaces the cached device inventory for one node from a
// live daemon metadata pull.
func (s *kpiStore) ReplaceNodeDevices(business, node string, devices []int) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("kpi store disabled")
	}
	if business == "" || node == "" {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM kpi_device_inventory WHERE business = ? AND node = ?`, business, node); err != nil {
		return err
	}
	stmt, err := tx.Prepare(`INSERT OR IGNORE INTO kpi_device_inventory (business, node, device) VALUES (?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	seen := make(map[int]bool, len(devices))
	for _, device := range devices {
		if device < 0 || seen[device] {
			continue
		}
		seen[device] = true
		if _, err := stmt.Exec(business, node, device); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ReplaceNodeProcesses replaces the cached Python GC process identity inventory
// for one node from a live daemon metadata/aggregate pull.
func (s *kpiStore) ReplaceNodeProcesses(business, node string, processes []kpiProcessInfo) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("kpi store disabled")
	}
	if business == "" || node == "" {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM kpi_process_inventory WHERE business = ? AND node = ?`, business, node); err != nil {
		return err
	}
	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO kpi_process_inventory (business, node, pid, comm) VALUES (?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	okPIDs := make(map[int]bool)
	for _, process := range processes {
		if process.PID < 0 || okPIDs[process.PID] {
			continue
		}
		okPIDs[process.PID] = true
		if _, err := stmt.Exec(business, node, process.PID, process.Comm); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Processes returns the cached Python GC process identities for a business.
func (s *kpiStore) Processes(business string) ([]kpiProcessInfo, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT node, pid, comm FROM kpi_process_inventory
		WHERE business = ? ORDER BY node, pid`, business)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]kpiProcessInfo, 0)
	for rows.Next() {
		var process kpiProcessInfo
		if err := rows.Scan(&process.Node, &process.PID, &process.Comm); err != nil {
			return nil, err
		}
		out = append(out, process)
	}
	return out, rows.Err()
}

// SetProcessFilter replaces one node's Python GC process allowlist.
func (s *kpiStore) SetProcessFilter(business, node string, pids []int, filterAll bool) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("kpi store disabled")
	}
	if node == "" {
		return fmt.Errorf("node is required")
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM kpi_process_filter WHERE business = ? AND node = ?`, business, node); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_process_filter_all WHERE business = ? AND node = ?`, business, node); err != nil {
		return err
	}
	if filterAll {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO kpi_process_filter_all (business, node) VALUES (?, ?)`, business, node); err != nil {
			return err
		}
		return tx.Commit()
	}
	stmt, err := tx.Prepare(`INSERT OR IGNORE INTO kpi_process_filter (business, node, pid) VALUES (?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	seen := make(map[int]bool, len(pids))
	for _, pid := range pids {
		if pid < 0 || seen[pid] {
			continue
		}
		seen[pid] = true
		if _, err := stmt.Exec(business, node, pid); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ProcessFilters returns the stored Python GC process allowlists for a business.
func (s *kpiStore) ProcessFilters(business string) ([]kpiProcessFilter, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT node, pid FROM kpi_process_filter WHERE business = ? ORDER BY node, pid`, business)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byNode := make(map[string][]int)
	var order []string
	for rows.Next() {
		var node string
		var pid int
		if err := rows.Scan(&node, &pid); err != nil {
			return nil, err
		}
		if _, ok := byNode[node]; !ok {
			order = append(order, node)
		}
		byNode[node] = append(byNode[node], pid)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	allRows, err := s.db.Query(`SELECT node FROM kpi_process_filter_all WHERE business = ? ORDER BY node`, business)
	if err != nil {
		return nil, err
	}
	defer allRows.Close()
	allNodes := make(map[string]bool)
	for allRows.Next() {
		var node string
		if err := allRows.Scan(&node); err != nil {
			return nil, err
		}
		if _, ok := byNode[node]; !ok {
			order = append(order, node)
		}
		allNodes[node] = true
	}
	if err := allRows.Err(); err != nil {
		return nil, err
	}
	out := make([]kpiProcessFilter, 0, len(order))
	for _, node := range order {
		pids := byNode[node]
		if pids == nil {
			pids = []int{}
		}
		out = append(out, kpiProcessFilter{Node: node, PIDs: pids, FilterAll: allNodes[node]})
	}
	return out, nil
}

// AggregatedCycle returns the aggregated device rows stored for one business at
// one center detection cycle timestamp, grouped by annotated node label.
func (s *kpiStore) AggregatedCycle(business string, ts int64) (map[string][]kpiStoredSample, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT node, device, ts, metrics FROM kpi_aggregated_samples
		WHERE business = ? AND ts = ? ORDER BY node, device`, business, ts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string][]kpiStoredSample)
	for rows.Next() {
		var node string
		var sample kpiStoredSample
		var raw string
		if err := rows.Scan(&node, &sample.Device, &sample.Ts, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &sample.Metrics); err != nil {
			continue
		}
		out[node] = append(out[node], sample)
	}
	return out, rows.Err()
}

// LatestAggregateWindowEnd returns the newest daemon-local window_end already
// stored for one daemon. The center uses it to reject a stale daemon window
// without ever comparing daemon timestamps to center wall-clock time.
func (s *kpiStore) LatestAggregateWindowEnd(business, daemon string) (int64, error) {
	if s == nil || s.db == nil {
		return 0, fmt.Errorf("kpi store disabled")
	}
	var end int64
	err := s.db.QueryRow(`SELECT COALESCE(MAX(window_end), 0) FROM kpi_aggregated_samples
		WHERE business = ? AND daemon = ?`, business, daemon).Scan(&end)
	return end, err
}

// DaemonNodes returns the node labels a daemon has reported under, used to
// reset consecutive-anomaly streaks when that daemon is missing from a cycle.
func (s *kpiStore) DaemonNodes(business, daemon string) ([]string, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT node FROM kpi_aggregated_samples WHERE business = ? AND daemon = ?
		UNION SELECT node FROM kpi_samples WHERE business = ? AND daemon = ? ORDER BY node`,
		business, daemon, business, daemon)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var node string
		if err := rows.Scan(&node); err != nil {
			return nil, err
		}
		if node != "" {
			out = append(out, node)
		}
	}
	return out, rows.Err()
}

// useAggregatedTable reports whether a business has new-style aggregated rows;
// query methods then read that table instead of the legacy raw kpi_samples table.
func (s *kpiStore) useAggregatedTable(business string) bool {
	var one int
	if err := s.db.QueryRow(`SELECT 1 FROM kpi_aggregated_samples WHERE business = ? LIMIT 1`, business).Scan(&one); err != nil {
		return false
	}
	return true
}

func (s *kpiStore) kpiTable(business string) string {
	if s.useAggregatedTable(business) {
		return "kpi_aggregated_samples"
	}
	return "kpi_samples"
}

// InsertVLLMMetrics stores one point per engine for a business. Duplicate
// (business, engine, ts) rows are idempotent.
func (s *kpiStore) InsertVLLMMetrics(business string, points map[string]metricPoint) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("kpi store disabled")
	}
	if len(points) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO vllm_metrics_samples
		(business, engine, ts, ttft, tpot, reqs, running, waiting, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	now := time.Now().Unix()
	for engine, p := range points {
		if _, err := stmt.Exec(business, engine, p.Ts, p.TTFT, p.TPOT, p.Reqs, p.Running, p.Waiting, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// VLLMMetricsRange returns raw 20-second TTFT/TPOT points ordered by engine, ts.
func (s *kpiStore) VLLMMetricsRange(business string, from, to int64) (map[string][]metricPoint, error) {
	out := map[string][]metricPoint{}
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT engine, ts, ttft, tpot, reqs, running, waiting
		FROM vllm_metrics_samples
		WHERE business = ? AND ts >= ? AND ts <= ?
		ORDER BY engine, ts`, business, from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var engine string
		var p metricPoint
		if err := rows.Scan(&engine, &p.Ts, &p.TTFT, &p.TPOT, &p.Reqs, &p.Running, &p.Waiting); err != nil {
			return nil, err
		}
		out[engine] = append(out[engine], p)
	}
	return out, rows.Err()
}

// PruneVLLMMetrics deletes raw TTFT/TPOT points older than retention.
func (s *kpiStore) PruneVLLMMetrics(retention time.Duration) (int64, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	if retention <= 0 {
		retention = 7 * 24 * time.Hour
	}
	cutoff := time.Now().Add(-retention).Unix()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.Exec(`DELETE FROM vllm_metrics_samples WHERE ts < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// Latest returns the newest sample per (daemon, node, device) for a business,
// after applying the stored card allowlist.
func (s *kpiStore) Latest(business, node string, device *int) ([]kpiRow, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	table := s.kpiTable(business)
	query := fmt.Sprintf(`SELECT k.daemon, k.node, k.ts, k.device, k.metrics
		FROM %[1]s k
		JOIN (
			SELECT daemon, node, device, MAX(ts) AS max_ts
			FROM %[1]s WHERE business = ?
			GROUP BY daemon, node, device
		) m ON k.daemon = m.daemon AND k.node = m.node
			AND k.device = m.device AND k.ts = m.max_ts
		WHERE k.business = ?`, table)
	args := []any{business, business}
	filterSQL, filterArgs := kpiFilterSQL("k", node, device)
	query += " AND " + filterSQL
	args = append(args, filterArgs...)
	query += " ORDER BY k.node, k.device"

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanKPIRows(rows)
}

// History returns samples in [from, to] after applying the card allowlist. The
// result is oldest-first; limit caps the number of returned rows and keeps the
// newest samples inside the range.
func (s *kpiStore) History(business string, from, to int64, node string, device *int, limit int) ([]kpiRow, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	if limit <= 0 {
		limit = 1000
	}
	if limit > 100000 {
		limit = 100000
	}
	table := s.kpiTable(business)
	query := fmt.Sprintf(`SELECT k.daemon, k.node, k.ts, k.device, k.metrics
		FROM %s k
		WHERE k.business = ? AND k.ts >= ? AND k.ts <= ?`, table)
	args := []any{business, from, to}
	filterSQL, filterArgs := kpiFilterSQL("k", node, device)
	query += " AND " + filterSQL
	args = append(args, filterArgs...)
	query += " ORDER BY k.ts DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out, err := scanKPIRows(rows)
	if err != nil {
		return nil, err
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}

// SetFilter replaces the filter for one (business, node). filterAll means every
// device is filtered out; otherwise devices is the allowlist and an empty slice
// removes the filter (all devices allowed).
func (s *kpiStore) SetFilter(business, node string, devices []int, filterAll bool) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("kpi store disabled")
	}
	if node == "" {
		return fmt.Errorf("node is required")
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM kpi_card_filter WHERE business = ? AND node = ?`, business, node); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_filter_all WHERE business = ? AND node = ?`, business, node); err != nil {
		return err
	}
	if filterAll {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO kpi_filter_all (business, node) VALUES (?, ?)`, business, node); err != nil {
			return err
		}
		return tx.Commit()
	}
	stmt, err := tx.Prepare(`INSERT OR IGNORE INTO kpi_card_filter (business, node, device) VALUES (?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	seen := make(map[int]bool, len(devices))
	for _, device := range devices {
		if device < 0 || seen[device] {
			continue
		}
		seen[device] = true
		if _, err := stmt.Exec(business, node, device); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Devices returns the node/device pairs present in the latest KPI data for a
// business, ignoring any allowlist. Python GC process rows (keyed by PID) are
// excluded: processes are selected separately via process filters.
func (s *kpiStore) Devices(business string) ([]kpiFilter, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	processSet := make(map[string]map[int]bool)
	procRows, err := s.db.Query(`SELECT node, pid FROM kpi_process_inventory WHERE business = ?`, business)
	if err != nil {
		return nil, err
	}
	for procRows.Next() {
		var node string
		var pid int
		if err := procRows.Scan(&node, &pid); err != nil {
			procRows.Close()
			return nil, err
		}
		if processSet[node] == nil {
			processSet[node] = make(map[int]bool)
		}
		processSet[node][pid] = true
	}
	if err := procRows.Err(); err != nil {
		procRows.Close()
		return nil, err
	}
	procRows.Close()

	byNode := make(map[string]map[int]bool)
	addDevice := func(node string, device int) {
		if node == "" || device < 0 || processSet[node][device] {
			return
		}
		if byNode[node] == nil {
			byNode[node] = make(map[int]bool)
		}
		byNode[node][device] = true
	}

	table := s.kpiTable(business)
	query := fmt.Sprintf(`SELECT k.node, k.device, k.metrics
		FROM %[1]s k
		JOIN (
			SELECT daemon, node, device, MAX(ts) AS max_ts
			FROM %[1]s WHERE business = ?
			GROUP BY daemon, node, device
		) m ON k.daemon = m.daemon AND k.node = m.node
			AND k.device = m.device AND k.ts = m.max_ts
		WHERE k.business = ?
		ORDER BY k.node, k.device`, table)
	rows, err := s.db.Query(query, business, business)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var node, raw string
		var device int
		if err := rows.Scan(&node, &device, &raw); err != nil {
			rows.Close()
			return nil, err
		}
		var metrics map[string]float64
		if json.Unmarshal([]byte(raw), &metrics) == nil && isPythonGCProcessMetrics(metrics) {
			continue
		}
		addDevice(node, device)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	invRows, err := s.db.Query(`SELECT node, device FROM kpi_device_inventory WHERE business = ? ORDER BY node, device`, business)
	if err != nil {
		return nil, err
	}
	for invRows.Next() {
		var node string
		var device int
		if err := invRows.Scan(&node, &device); err != nil {
			invRows.Close()
			return nil, err
		}
		addDevice(node, device)
	}
	if err := invRows.Err(); err != nil {
		invRows.Close()
		return nil, err
	}
	invRows.Close()

	nodes := make([]string, 0, len(byNode))
	for node := range byNode {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	out := make([]kpiFilter, 0, len(nodes))
	for _, node := range nodes {
		devices := make([]int, 0, len(byNode[node]))
		for device := range byNode[node] {
			devices = append(devices, device)
		}
		sort.Ints(devices)
		out = append(out, kpiFilter{Node: node, Devices: devices})
	}
	return out, nil
}

// Filters returns the stored card allowlists for a business.
func (s *kpiStore) Filters(business string) ([]kpiFilter, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT node, device FROM kpi_card_filter WHERE business = ? ORDER BY node, device`, business)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byNode := make(map[string][]int)
	var order []string
	for rows.Next() {
		var node string
		var device int
		if err := rows.Scan(&node, &device); err != nil {
			return nil, err
		}
		if _, ok := byNode[node]; !ok {
			order = append(order, node)
		}
		byNode[node] = append(byNode[node], device)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	allRows, err := s.db.Query(`SELECT node FROM kpi_filter_all WHERE business = ? ORDER BY node`, business)
	if err != nil {
		return nil, err
	}
	defer allRows.Close()
	allNodes := make(map[string]bool)
	for allRows.Next() {
		var node string
		if err := allRows.Scan(&node); err != nil {
			return nil, err
		}
		if _, ok := byNode[node]; !ok {
			order = append(order, node)
		}
		allNodes[node] = true
	}
	if err := allRows.Err(); err != nil {
		return nil, err
	}

	out := make([]kpiFilter, 0, len(order))
	for _, node := range order {
		devices := byNode[node]
		if devices == nil {
			devices = []int{}
		}
		out = append(out, kpiFilter{Node: node, Devices: devices, FilterAll: allNodes[node]})
	}
	return out, nil
}

// MetricNames returns the union of metric names present in uploaded kpi_samples
// rows for the business, ordered by name. It is served by the incrementally
// maintained kpi_metric_names index.
func (s *kpiStore) MetricNames(business string) ([]string, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT metric FROM kpi_metric_names WHERE business = ? ORDER BY metric`, business)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if name != "" {
			out = append(out, name)
		}
	}
	return out, rows.Err()
}

// MetricFilter returns the business's selected KPI metrics. When nothing has
// been saved, the legacy default three metrics intersected with uploaded data
// are returned.
func (s *kpiStore) MetricFilter(business string) ([]string, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	var raw string
	err := s.db.QueryRow(`SELECT metrics FROM kpi_metric_filter WHERE business = ?`, business).Scan(&raw)
	if err == sql.ErrNoRows {
		uploaded, err := s.MetricNames(business)
		if err != nil {
			return nil, err
		}
		have := make(map[string]bool, len(uploaded))
		for _, name := range uploaded {
			have[name] = true
		}
		out := make([]string, 0, len(defaultKPIMetricNames))
		for _, name := range defaultKPIMetricNames {
			if have[name] {
				out = append(out, name)
			}
		}
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	var list []string
	if err := json.Unmarshal([]byte(raw), &list); err != nil {
		return nil, err
	}
	out := normalizeKPIMetricSelection(list)
	if out == nil {
		out = []string{}
	}
	filtered := out[:0]
	for _, name := range out {
		if !isObsoletePythonGCMetricName(name) {
			filtered = append(filtered, name)
		}
	}
	out = filtered
	return out, nil
}

// SetMetricFilter replaces the business-wide selected KPI metrics. An empty
// slice is meaningful: no metric is detected until the user selects one.
func (s *kpiStore) SetMetricFilter(business string, metrics []string) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("kpi store disabled")
	}
	metrics = normalizeKPIMetricSelection(metrics)
	raw, err := json.Marshal(metrics)
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err = s.db.Exec(`INSERT OR REPLACE INTO kpi_metric_filter (business, metrics) VALUES (?, ?)`, business, string(raw))
	return err
}

// DeleteBusiness removes all KPI samples and filters for a business.
func (s *kpiStore) DeleteBusiness(business string) error {
	if s == nil || s.db == nil {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM kpi_samples WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_aggregated_samples WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_device_inventory WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_process_inventory WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_process_filter WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_process_filter_all WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_card_filter WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_filter_all WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_metric_filter WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_metric_names WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_anomaly WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_debug_detail WHERE business = ?`, business); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM kpi_detect_run WHERE business = ?`, business); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.clearSeriesCache()
	return nil
}

func scanKPIRows(rows *sql.Rows) ([]kpiRow, error) {
	out := make([]kpiRow, 0)
	for rows.Next() {
		var row kpiRow
		var raw string
		if err := rows.Scan(&row.Daemon, &row.Node, &row.Ts, &row.Device, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &row.Metrics); err != nil {
			row.Metrics = map[string]float64{}
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// kpiFilterSQL returns the allowlist predicate for alias (a table alias). If a
// node has any filter rows, only those devices are allowed; otherwise all devices
// on that node are allowed.
func kpiFilterSQL(alias, node string, device *int) (string, []any) {
	clause := `NOT EXISTS (
			SELECT 1 FROM kpi_filter_all a
			WHERE a.business = ` + alias + `.business AND a.node = ` + alias + `.node
		) AND (NOT EXISTS (
			SELECT 1 FROM kpi_card_filter f
			WHERE f.business = ` + alias + `.business AND f.node = ` + alias + `.node
		) OR EXISTS (
			SELECT 1 FROM kpi_card_filter f
			WHERE f.business = ` + alias + `.business AND f.node = ` + alias + `.node
				AND f.device = ` + alias + `.device
		))`
	args := []any{}
	if node != "" {
		clause += " AND " + alias + ".node = ?"
		args = append(args, node)
	}
	if device != nil {
		clause += " AND " + alias + ".device = ?"
		args = append(args, *device)
	}
	return clause, args
}

// parseDeviceFilter parses an optional ?device=N query parameter.
func parseDeviceFilter(raw string) (*int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return nil, fmt.Errorf("invalid device %q", raw)
	}
	return &n, nil
}

// kpiStoredSample is one raw KPI row returned by RecentSamples.
type kpiStoredSample struct {
	Device  int
	Ts      int64
	Metrics map[string]float64
}

// kpiRefPoint is one historical point used to build the reference window.
type kpiRefPoint struct {
	Ts      int64
	Metrics map[string]float64
}

// ensureKPIAnomalyColumns adds columns introduced after the initial schema to an
// existing kpi_anomaly table. Old rows keep their zero defaults.
func ensureKPIAnomalyColumns(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(kpi_anomaly)`)
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		existing[name] = true
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	cols := []struct {
		name string
		ddl  string
	}{
		{"reference_admitted", "reference_admitted INTEGER NOT NULL DEFAULT 0"},
		{"center", "center REAL NOT NULL DEFAULT 0"},
		{"ratio", "ratio REAL NOT NULL DEFAULT 0"},
		{"baseline_count", "baseline_count INTEGER NOT NULL DEFAULT 0"},
		{"clusters", "clusters TEXT NOT NULL DEFAULT ''"},
	}
	for _, col := range cols {
		if existing[col.name] {
			continue
		}
		if _, err := db.Exec(`ALTER TABLE kpi_anomaly ADD COLUMN ` + col.ddl); err != nil {
			return err
		}
	}
	return nil
}

// dropKPIrunGlobalShiftColumn removes the obsolete global_shift column from an
// existing kpi_detect_run table (SQLite >= 3.35 supports DROP COLUMN). New
// databases never create it.
func dropKPIrunGlobalShiftColumn(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(kpi_detect_run)`)
	if err != nil {
		return err
	}
	has := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "global_shift" {
			has = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if !has {
		return nil
	}
	_, err = db.Exec(`ALTER TABLE kpi_detect_run DROP COLUMN global_shift`)
	return err
}

// ensureKPILoadColumns adds the observe-only /metrics load-state columns to an
// existing kpi_detect_run table. Historical rows default to unknown/0.
func ensureKPILoadColumns(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(kpi_detect_run)`)
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		existing[name] = true
	}
	rows.Close()
	cols := []struct {
		name string
		ddl  string
	}{
		{"load_state", "load_state TEXT NOT NULL DEFAULT 'unknown'"},
		{"reqs_5m", "reqs_5m REAL NOT NULL DEFAULT 0"},
		{"running_p90", "running_p90 REAL NOT NULL DEFAULT 0"},
		{"load_ratio", "load_ratio REAL NOT NULL DEFAULT 0"},
		{"metrics_fresh", "metrics_fresh INTEGER NOT NULL DEFAULT 0"},
	}
	for _, col := range cols {
		if existing[col.name] {
			continue
		}
		if _, err := db.Exec(`ALTER TABLE kpi_detect_run ADD COLUMN ` + col.ddl); err != nil {
			return err
		}
	}
	return nil
}

// kpiAnomaly is one detected space anomaly (and, for historical rows, time).
type kpiAnomaly struct {
	Business          string              `json:"business"`
	Node              string              `json:"node"`
	Device            int                 `json:"device"`
	Ts                int64               `json:"ts"`
	Metric            string              `json:"metric"`
	Kind              string              `json:"kind"` // "time" or "space"
	Value             float64             `json:"value"`
	Median            float64             `json:"median"`
	Mad               float64             `json:"mad"`
	Z                 float64             `json:"z"`
	Center            float64             `json:"center"`
	Ratio             float64             `json:"ratio"`
	BaselineCount     int                 `json:"baseline_count"`
	Clusters          [][]kpiClusterPoint `json:"clusters,omitempty"`
	ReferenceAdmitted bool                `json:"-"`
}

// kpiDebugRow is one device×metric row for the console debug table. It is
// stored per node/ts as a JSON array so normal (non-anomalous) devices remain
// visible without bloating kpi_anomaly.
type kpiDebugRow struct {
	Ts            int64               `json:"ts"`
	Node          string              `json:"node"`
	Device        int                 `json:"device"`
	Metric        string              `json:"metric"`
	Kind          string              `json:"kind"`
	Value         float64             `json:"value"`
	Center        float64             `json:"center"`
	Ratio         float64             `json:"ratio"`
	BaselineCount int                 `json:"baseline_count"`
	BandLow       float64             `json:"band_low"`
	BandHigh      float64             `json:"band_high"`
	Status        string              `json:"status"` // anomaly / ok / missing / skipped
	LoadState     string              `json:"load_state,omitempty"`
	Clusters      [][]kpiClusterPoint `json:"clusters,omitempty"`
}

// InsertDebugDetails stores one node's full device×metric detail snapshot.
func (s *kpiStore) InsertDebugDetails(business, node string, ts int64, rows []kpiDebugRow) error {
	if s == nil || s.db == nil || len(rows) == 0 {
		return nil
	}
	raw, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err = s.db.Exec(`INSERT OR REPLACE INTO kpi_debug_detail
		(business, node, ts, details) VALUES (?, ?, ?, ?)`, business, node, ts, string(raw))
	return err
}

// DebugDetails returns all node/device/metric rows for one business detection ts.
func (s *kpiStore) DebugDetails(business string, ts int64) ([]kpiDebugRow, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT details FROM kpi_debug_detail
		WHERE business = ? AND ts = ? ORDER BY node`, business, ts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []kpiDebugRow
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var list []kpiDebugRow
		if raw != "" {
			if err := json.Unmarshal([]byte(raw), &list); err != nil {
				continue
			}
		}
		out = append(out, list...)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sortKPIDebugRows(out)
	return out, nil
}

// kpiSeriesRow is one downsampled chart point with dynamic metric values.
type kpiSeriesRow struct {
	Node    string
	Device  int
	Ts      int64
	Metrics map[string]float64
}

// SeriesMetrics returns downsampled KPI points for the requested metrics in
// [from, to]. step is the bucket size in seconds.
func (s *kpiStore) SeriesMetrics(business string, from, to, step int64, metrics []string) ([]kpiSeriesRow, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	if len(metrics) == 0 {
		return []kpiSeriesRow{}, nil
	}
	if step <= 0 {
		step = 5
	}
	cacheKey := business + "|" + strconv.FormatInt(step, 10) + "|" + strconv.FormatInt(from/step, 10) + "|" + strings.Join(metrics, ",")
	s.seriesMu.Lock()
	if e, ok := s.seriesCache[cacheKey]; ok && time.Since(e.at) < 30*time.Second {
		rows := e.rows
		s.seriesMu.Unlock()
		return rows, nil
	}
	s.seriesMu.Unlock()

	placeholders := make([]string, len(metrics))
	args := make([]any, 0, 5+len(metrics))
	args = append(args, step, step, business, from, to)
	for i, metric := range metrics {
		placeholders[i] = "?"
		args = append(args, metric)
	}
	table := s.kpiTable(business)
	query := fmt.Sprintf(`SELECT k.node, k.device, (k.ts / ?) * ? AS bucket, j.key, AVG(j.value)
		FROM %s k, json_each(k.metrics) j
		WHERE k.business = ? AND k.ts >= ? AND k.ts <= ?
			AND j.type IN ('integer', 'real')
			AND j.key IN (`+strings.Join(placeholders, ",")+`)
		GROUP BY k.node, k.device, bucket, j.key
		ORDER BY k.node, k.device, bucket, j.key`, table)
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type key struct {
		node   string
		device int
		ts     int64
	}
	byKey := make(map[key]*kpiSeriesRow)
	for rows.Next() {
		var node, metric string
		var device, bucket int64
		var avg float64
		if err := rows.Scan(&node, &device, &bucket, &metric, &avg); err != nil {
			return nil, err
		}
		k := key{node: node, device: int(device), ts: bucket}
		row := byKey[k]
		if row == nil {
			row = &kpiSeriesRow{Node: node, Device: int(device), Ts: bucket, Metrics: make(map[string]float64)}
			byKey[k] = row
		}
		row.Metrics[metric] = avg
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]kpiSeriesRow, 0, len(byKey))
	for _, row := range byKey {
		out = append(out, *row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Node != out[j].Node {
			return out[i].Node < out[j].Node
		}
		if out[i].Device != out[j].Device {
			return out[i].Device < out[j].Device
		}
		return out[i].Ts < out[j].Ts
	})
	s.seriesMu.Lock()
	if len(s.seriesCache) >= 64 {
		s.seriesCache = make(map[string]kpiSeriesCacheEntry)
	}
	s.seriesCache[cacheKey] = kpiSeriesCacheEntry{at: time.Now(), rows: out}
	s.seriesMu.Unlock()
	return out, nil
}

// Series returns downsampled KPI points for the business's currently selected
// metric filter.
func (s *kpiStore) Series(business string, from, to, step int64) ([]kpiSeriesRow, error) {
	metrics, err := s.MetricFilter(business)
	if err != nil {
		return nil, err
	}
	return s.SeriesMetrics(business, from, to, step, metrics)
}

// clearSeriesCache drops cached chart series after a write.
func (s *kpiStore) clearSeriesCache() {
	if s == nil {
		return
	}
	s.seriesMu.Lock()
	s.seriesCache = make(map[string]kpiSeriesCacheEntry)
	s.seriesMu.Unlock()
}

// NodesDevices returns the node → devices map observed for a business.
func (s *kpiStore) NodesDevices(business string) (map[string][]int, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	table := s.kpiTable(business)
	rows, err := s.db.Query(fmt.Sprintf(`SELECT DISTINCT node, device FROM %s WHERE business = ? ORDER BY node, device`, table), business)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string][]int)
	for rows.Next() {
		var node string
		var device int
		if err := rows.Scan(&node, &device); err != nil {
			return nil, err
		}
		out[node] = append(out[node], device)
	}
	return out, rows.Err()
}

// LatestSampleTs returns the newest raw KPI timestamp for one node.
func (s *kpiStore) LatestSampleTs(business, node string) (int64, error) {
	if s == nil || s.db == nil {
		return 0, fmt.Errorf("kpi store disabled")
	}
	var ts sql.NullInt64
	if err := s.db.QueryRow(`SELECT MAX(ts) FROM kpi_samples WHERE business = ? AND node = ?`, business, node).Scan(&ts); err != nil {
		return 0, err
	}
	if !ts.Valid {
		return 0, nil
	}
	return ts.Int64, nil
}

// RecentSamples returns raw KPI rows at or after since for one node.
func (s *kpiStore) RecentSamples(business, node string, since int64) ([]kpiStoredSample, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT device, ts, metrics FROM kpi_samples
		WHERE business = ? AND node = ? AND ts >= ? ORDER BY ts`, business, node, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]kpiStoredSample, 0)
	for rows.Next() {
		var sample kpiStoredSample
		var raw string
		if err := rows.Scan(&sample.Device, &sample.Ts, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &sample.Metrics); err != nil {
			continue
		}
		out = append(out, sample)
	}
	return out, rows.Err()
}

// ReferenceCount returns how many historical samples fall in [from, to),
// excluding windows already marked anomalous (unless admitted). It is the
// space-only detector's reference-window health check (kpiMinReferencePoints).
func (s *kpiStore) ReferenceCount(business, node string, from, to, excludeWindowSec int64) (int, error) {
	if s == nil || s.db == nil {
		return 0, fmt.Errorf("kpi store disabled")
	}
	if excludeWindowSec < 1 {
		excludeWindowSec = 1
	}
	table := s.kpiTable(business)
	var count int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM (
		SELECT 1 FROM `+table+` s
		WHERE s.business = ? AND s.node = ? AND s.ts >= ? AND s.ts < ?
		AND NOT EXISTS (
			SELECT 1 FROM kpi_anomaly a
			WHERE a.business = s.business AND a.node = s.node AND a.device = s.device
				AND s.ts > a.ts - ? AND s.ts <= a.ts
				AND a.reference_admitted = 0
		)
		LIMIT ?
	)`, business, node, from, to, excludeWindowSec, kpiReferenceLimit).Scan(&count)
	return count, err
}

// ReferenceSamples returns the last limit historical rows for one device before
// beforeTs, excluding any (device, ts) window already marked anomalous.
func (s *kpiStore) ReferenceSamples(business, node string, device int, sinceTs, beforeTs int64, excludeWindowSec int64, limit int) ([]kpiRefPoint, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	if limit <= 0 {
		limit = 10000
	}
	if excludeWindowSec < 1 {
		excludeWindowSec = 1
	}
	table := s.kpiTable(business)
	query := `SELECT s.ts, s.metrics FROM ` + table + ` s
		WHERE s.business = ? AND s.node = ? AND s.device = ? AND s.ts < ?
		AND NOT EXISTS (
			SELECT 1 FROM kpi_anomaly a
			WHERE a.business = s.business AND a.node = s.node AND a.device = s.device
				AND s.ts > a.ts - ? AND s.ts <= a.ts
				AND a.reference_admitted = 0
		)`
	args := []any{business, node, device, beforeTs, excludeWindowSec}
	if sinceTs > 0 {
		query += " AND s.ts >= ?"
		args = append(args, sinceTs)
	}
	query += " ORDER BY s.ts DESC LIMIT ?"
	args = append(args, limit)
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]kpiRefPoint, 0, limit)
	for rows.Next() {
		var point kpiRefPoint
		var raw string
		if err := rows.Scan(&point.Ts, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &point.Metrics); err != nil {
			continue
		}
		out = append(out, point)
	}
	return out, rows.Err()
}

// InsertAnomalies stores detected anomalies. Duplicate reports are idempotent.
func (s *kpiStore) InsertAnomalies(items []kpiAnomaly) error {
	if s == nil || s.db == nil || len(items) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		err = s.insertAnomaliesOnce(items)
		if err == nil || !strings.Contains(err.Error(), "locked") {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
	return err
}

func (s *kpiStore) insertAnomaliesOnce(items []kpiAnomaly) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO kpi_anomaly
		(business, node, device, ts, metric, kind, value, median, mad, z, center, ratio, baseline_count, clusters, reference_admitted, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	now := time.Now().Unix()
	for _, item := range items {
		clustersJSON := ""
		if len(item.Clusters) > 0 {
			raw, err := json.Marshal(item.Clusters)
			if err != nil {
				return err
			}
			clustersJSON = string(raw)
		}
		if _, err := stmt.Exec(item.Business, item.Node, item.Device, item.Ts, item.Metric,
			item.Kind, item.Value, item.Median, item.Mad, item.Z, item.Center, item.Ratio,
			item.BaselineCount, clustersJSON, boolInt(item.ReferenceAdmitted), now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// kpiDetectRun is one node's detection-cycle summary.
type kpiDetectRun struct {
	Business         string  `json:"business"`
	Node             string  `json:"node"`
	Ts               int64   `json:"ts"`
	Devices          int     `json:"devices"`
	Anomalies        int     `json:"anomalies"`
	Flagged          int     `json:"flagged"`
	ReferenceInvalid bool    `json:"reference_invalid"`
	LoadState        string  `json:"load_state"`
	Reqs5m           float64 `json:"reqs_5m"`
	RunningP90       float64 `json:"running_p90"`
	LoadRatio        float64 `json:"load_ratio"`
	MetricsFresh     bool    `json:"metrics_fresh"`
}

// InsertDetectRun records one detection cycle for a node.
func (s *kpiStore) InsertDetectRun(run kpiDetectRun) error {
	if s == nil || s.db == nil {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`INSERT OR REPLACE INTO kpi_detect_run
		(business, node, ts, devices, anomalies, flagged, reference_invalid,
		 load_state, reqs_5m, running_p90, load_ratio, metrics_fresh, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.Business, run.Node, run.Ts, run.Devices, run.Anomalies, run.Flagged,
		boolInt(run.ReferenceInvalid),
		run.LoadState, run.Reqs5m, run.RunningP90, run.LoadRatio, boolInt(run.MetricsFresh),
		time.Now().Unix())
	return err
}

// DetectRuns returns recent detection-cycle summaries for a business.
func (s *kpiStore) DetectRuns(business string, limit int) ([]kpiDetectRun, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.Query(`SELECT business, node, ts, devices, anomalies, flagged, reference_invalid,
			load_state, reqs_5m, running_p90, load_ratio, metrics_fresh
		FROM kpi_detect_run WHERE business = ? ORDER BY ts DESC LIMIT ?`, business, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]kpiDetectRun, 0)
	for rows.Next() {
		var run kpiDetectRun
		var invalid, fresh int
		if err := rows.Scan(&run.Business, &run.Node, &run.Ts, &run.Devices, &run.Anomalies, &run.Flagged,
			&invalid, &run.LoadState, &run.Reqs5m, &run.RunningP90, &run.LoadRatio, &fresh); err != nil {
			return nil, err
		}
		run.ReferenceInvalid = invalid != 0
		run.MetricsFresh = fresh != 0
		out = append(out, run)
	}
	return out, rows.Err()
}

// DetectRunsRange returns detection-cycle summaries in [from, to], newest first.
func (s *kpiStore) DetectRunsRange(business string, from, to int64, limit int) ([]kpiDetectRun, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	if limit <= 0 {
		limit = 5000
	}
	if limit > 20000 {
		limit = 20000
	}
	rows, err := s.db.Query(`SELECT business, node, ts, devices, anomalies, flagged, reference_invalid,
			load_state, reqs_5m, running_p90, load_ratio, metrics_fresh
		FROM kpi_detect_run WHERE business = ? AND ts >= ? AND ts <= ?
		ORDER BY ts DESC LIMIT ?`, business, from, to, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]kpiDetectRun, 0)
	for rows.Next() {
		var run kpiDetectRun
		var invalid, fresh int
		if err := rows.Scan(&run.Business, &run.Node, &run.Ts, &run.Devices, &run.Anomalies, &run.Flagged,
			&invalid, &run.LoadState, &run.Reqs5m, &run.RunningP90, &run.LoadRatio, &fresh); err != nil {
			return nil, err
		}
		run.ReferenceInvalid = invalid != 0
		run.MetricsFresh = fresh != 0
		out = append(out, run)
	}
	return out, rows.Err()
}

// ReportedDetectRunsRange returns only detection runs in [from, to] that have
// persistent report anomalies (kpi_anomaly) for the same node/ts, with the
// anomalies/flagged counts replaced by those persistent report counts.
func (s *kpiStore) ReportedDetectRunsRange(business string, from, to int64, limit int) ([]kpiDetectRun, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	if limit <= 0 {
		limit = 5000
	}
	if limit > 20000 {
		limit = 20000
	}
	rows, err := s.db.Query(`SELECT r.business, r.node, r.ts, r.devices,
			COUNT(DISTINCT a.device || '|' || a.metric || '|' || a.kind) AS anomalies,
			COUNT(DISTINCT a.device) AS flagged,
			r.reference_invalid, r.load_state, r.reqs_5m, r.running_p90, r.load_ratio, r.metrics_fresh
		FROM kpi_detect_run r
		JOIN kpi_anomaly a ON a.business = r.business AND a.node = r.node AND a.ts = r.ts
		WHERE r.business = ? AND r.ts >= ? AND r.ts <= ?
		GROUP BY r.business, r.node, r.ts
		ORDER BY r.ts DESC, r.node ASC LIMIT ?`, business, from, to, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]kpiDetectRun, 0)
	for rows.Next() {
		var run kpiDetectRun
		var invalid, fresh int
		if err := rows.Scan(&run.Business, &run.Node, &run.Ts, &run.Devices, &run.Anomalies, &run.Flagged,
			&invalid, &run.LoadState, &run.Reqs5m, &run.RunningP90, &run.LoadRatio, &fresh); err != nil {
			return nil, err
		}
		run.ReferenceInvalid = invalid != 0
		run.MetricsFresh = fresh != 0
		out = append(out, run)
	}
	return out, rows.Err()
}

// AnomaliesAt returns anomaly rows for one business at one detection ts.
func (s *kpiStore) AnomaliesAt(business string, ts int64) ([]kpiAnomaly, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	rows, err := s.db.Query(`SELECT business, node, device, ts, metric, kind, value, median, mad, z, center, ratio, baseline_count, clusters
		FROM kpi_anomaly WHERE business = ? AND ts = ? ORDER BY node, device, metric, kind`, business, ts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]kpiAnomaly, 0)
	for rows.Next() {
		var a kpiAnomaly
		var clustersJSON string
		if err := rows.Scan(&a.Business, &a.Node, &a.Device, &a.Ts, &a.Metric, &a.Kind,
			&a.Value, &a.Median, &a.Mad, &a.Z, &a.Center, &a.Ratio, &a.BaselineCount, &clustersJSON); err != nil {
			return nil, err
		}
		if clustersJSON != "" {
			_ = json.Unmarshal([]byte(clustersJSON), &a.Clusters)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// DeleteAnomaliesForMetric removes anomaly rows for a metric at specific ts.
func (s *kpiStore) DeleteAnomaliesForMetric(business, node, metric string, tsList []int64) error {
	if s == nil || s.db == nil || len(tsList) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`DELETE FROM kpi_anomaly WHERE business = ? AND node = ? AND metric = ? AND ts = ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, ts := range tsList {
		if _, err := stmt.Exec(business, node, metric, ts); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// PruneKPI deletes raw samples and anomaly details on their own retention
// schedules. kpi_detect_run is intentionally kept: it is tiny and is the audit
// trail for what the detector did on each cycle.
func (s *kpiStore) PruneKPI(sampleRetention, anomalyRetention time.Duration) (int64, error) {
	if s == nil || s.db == nil {
		return 0, nil
	}
	if sampleRetention <= 0 {
		sampleRetention = 48 * time.Hour
	}
	if anomalyRetention <= 0 {
		anomalyRetention = 30 * 24 * time.Hour
	}
	now := time.Now()
	sampleCutoff := now.Add(-sampleRetention).Unix()
	anomalyCutoff := now.Add(-anomalyRetention).Unix()
	s.writeMu.Lock()
	tx, err := s.db.Begin()
	if err != nil {
		s.writeMu.Unlock()
		return 0, err
	}
	var deleted int64
	for table, cutoff := range map[string]int64{
		"kpi_samples":            sampleCutoff,
		"kpi_aggregated_samples": sampleCutoff,
		"kpi_anomaly":            anomalyCutoff,
		"kpi_debug_detail":       anomalyCutoff,
	} {
		res, err := tx.Exec(`DELETE FROM `+table+` WHERE ts < ?`, cutoff)
		if err != nil {
			_ = tx.Rollback()
			s.writeMu.Unlock()
			return deleted, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			deleted += n
		}
	}
	if err := tx.Commit(); err != nil {
		s.writeMu.Unlock()
		return deleted, err
	}
	s.clearSeriesCache()
	// VACUUM cannot run inside a transaction. Reclaim space after deletion.
	if _, err := s.db.Exec(`VACUUM`); err != nil {
		s.writeMu.Unlock()
		return deleted, err
	}
	s.writeMu.Unlock()
	return deleted, nil
}

// RecentAnomalies returns recent anomaly rows for a business.
func (s *kpiStore) RecentAnomalies(business string, limit int) ([]kpiAnomaly, error) {
	if s == nil || s.db == nil {
		return nil, fmt.Errorf("kpi store disabled")
	}
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.Query(`SELECT business, node, device, ts, metric, kind, value, median, mad, z, center, ratio, baseline_count, clusters
		FROM kpi_anomaly WHERE business = ? ORDER BY ts DESC, device, metric LIMIT ?`, business, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]kpiAnomaly, 0)
	for rows.Next() {
		var a kpiAnomaly
		var clustersJSON string
		if err := rows.Scan(&a.Business, &a.Node, &a.Device, &a.Ts, &a.Metric, &a.Kind,
			&a.Value, &a.Median, &a.Mad, &a.Z, &a.Center, &a.Ratio, &a.BaselineCount, &clustersJSON); err != nil {
			return nil, err
		}
		if clustersJSON != "" {
			_ = json.Unmarshal([]byte(clustersJSON), &a.Clusters)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
