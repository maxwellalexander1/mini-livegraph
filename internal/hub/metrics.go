package hub

import (
	"encoding/json"
	"sync/atomic"
)

// Metrics holds process-wide atomic counters exposed at /metrics.
type Metrics struct {
	DBQueries atomic.Int64
	WalEvents atomic.Int64
	DiffsSent atomic.Int64
	BytesSent atomic.Int64
	Resyncs   atomic.Int64
}

// MetricsSnapshot is the JSON shape returned by /metrics.
type MetricsSnapshot struct {
	DBQueries int64 `json:"db_queries"`
	WalEvents int64 `json:"wal_events"`
	DiffsSent int64 `json:"diffs_sent"`
	BytesSent int64 `json:"bytes_sent"`
	Resyncs   int64 `json:"resyncs"`
}

// Snapshot returns a consistent point-in-time copy of the counters.
func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		DBQueries: m.DBQueries.Load(),
		WalEvents: m.WalEvents.Load(),
		DiffsSent: m.DiffsSent.Load(),
		BytesSent: m.BytesSent.Load(),
		Resyncs:   m.Resyncs.Load(),
	}
}

// MarshalJSON implements json.Marshaler so /metrics can encode Metrics directly.
func (m *Metrics) MarshalJSON() ([]byte, error) {
	return json.Marshal(m.Snapshot())
}
