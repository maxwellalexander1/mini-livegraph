package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
)

type metricsResp struct {
	DBQueries int64 `json:"db_queries"`
	WalEvents int64 `json:"wal_events"`
	DiffsSent int64 `json:"diffs_sent"`
	BytesSent int64 `json:"bytes_sent"`
	Resyncs   int64 `json:"resyncs"`
}

type wsMsg struct {
	Type    string            `json:"type"`
	SubID   string            `json:"sub_id"`
	Version uint64            `json:"version"`
	Rows    []json.RawMessage `json:"rows"`
	Upserts []json.RawMessage `json:"upserts"`
	Deletes []int64           `json:"deletes"`
}

type dbRow struct {
	ID       int64  `json:"id"`
	Author   string `json:"author"`
	Body     string `json:"body"`
	Resolved bool   `json:"resolved"`
}

func main() {
	mode := flag.String("mode", "all", "experiment mode: all | load | recovery")
	baseURL := flag.String("url", "http://localhost:8080", "running server base URL")
	dsn := flag.String("dsn", envOr("DATABASE_URL", "postgres://livegraph:livegraph@localhost:5433/livegraph?sslmode=disable"), "Postgres connection string")
	serverBin := flag.String("server-bin", "", "path to compiled cmd/server binary (required for recovery and all modes)")
	serverDir := flag.String("server-dir", ".", "working directory for managed server")
	addr := flag.String("addr", ":8080", "listen address for managed server")
	clientsN := flag.Int("clients", 500, "number of WebSocket clients")
	filesN := flag.Int("files", 10, "number of files/queries to spread clients across")
	rate := flag.Int("rate", 100, "steady writes per second")
	duration := flag.Duration("duration", 10*time.Second, "steady load duration")
	burst := flag.Int("burst", 200, "number of writes in burst phase")
	flag.Parse()

	if *mode != "all" && *mode != "load" && *mode != "recovery" {
		log.Fatalf("invalid -mode %q (want all, load, or recovery)", *mode)
	}
	if *clientsN <= 0 || *filesN <= 0 || *clientsN < *filesN || *rate <= 0 || *burst < 0 {
		log.Fatalf("invalid benchmark parameters")
	}

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		log.Fatalf("pgxpool: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("ping postgres: %v", err)
	}

	needServer := *mode == "all" || *mode == "recovery"
	var srv *serverProc
	if needServer {
		if *serverBin == "" {
			log.Fatalf("-server-bin is required for -mode=%s", *mode)
		}
		srv = &serverProc{
			bin: *serverBin, dir: *serverDir, addr: *addr, dsn: *dsn, url: strings.TrimRight(*baseURL, "/"),
		}
		srv.logPath = fmt.Sprintf("%s/mini-livegraph-bench-server-%d.log", os.TempDir(), time.Now().UnixNano())
		if err := srv.start(); err != nil {
			log.Fatalf("start server: %v", err)
		}
		if err := srv.waitReady(10 * time.Second); err != nil {
			log.Fatalf("%v", err)
		}
		fmt.Printf("managed server pid=%d log=%s\n", srv.cmd.Process.Pid, srv.logPath)
		defer srv.stop()
	}

	if *mode == "load" || *mode == "all" {
		if err := runLoad(ctx, *baseURL, *dsn, pool, loadConfig{
			clients:  *clientsN,
			files:    *filesN,
			rate:     *rate,
			duration: *duration,
			burst:    *burst,
		}); err != nil {
			log.Fatalf("load experiments: %v", err)
		}
	}

	if *mode == "recovery" || *mode == "all" {
		if err := runRecovery(ctx, pool, srv, *baseURL); err != nil {
			log.Fatalf("recovery experiment: %v", err)
		}
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// ---------- server process management (crash-recovery test) ----------

type serverProc struct {
	bin, dir, addr, dsn, url, logPath string

	cmd     *exec.Cmd
	logFile *os.File
	waitCh  chan error
}

func (s *serverProc) start() error {
	lf, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(s.bin)
	cmd.Dir = s.dir
	cmd.Env = append(os.Environ(), "DATABASE_URL="+s.dsn, "ADDR="+s.addr)
	cmd.Stdout = lf
	cmd.Stderr = lf
	if err := cmd.Start(); err != nil {
		lf.Close()
		return err
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	s.cmd = cmd
	s.logFile = lf
	s.waitCh = waitCh
	return nil
}

func (s *serverProc) waitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case err := <-s.waitCh:
			return fmt.Errorf("server exited before ready: %v (log %s)", err, s.logPath)
		default:
		}
		if _, err := getMetrics(s.url); err == nil {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("server not ready after %s (log %s)", timeout, s.logPath)
}

// kill9 sends SIGKILL to the server process and waits for it to be reaped.
func (s *serverProc) kill9() {
	if s.cmd == nil || s.cmd.Process == nil {
		return
	}
	_ = s.cmd.Process.Kill()
	select {
	case <-s.waitCh:
	case <-time.After(2 * time.Second):
	}
	if s.logFile != nil {
		s.logFile.Close()
		s.logFile = nil
	}
	s.cmd = nil
}

func (s *serverProc) stop() {
	s.kill9()
}

func getMetrics(baseURL string) (metricsResp, error) {
	var m metricsResp
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/metrics", nil)
	if err != nil {
		return m, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return m, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return m, fmt.Errorf("metrics HTTP %d", resp.StatusCode)
	}
	return m, json.NewDecoder(resp.Body).Decode(&m)
}

// ---------- Experiment 1 & 2: load, coalescing, payload, latency ----------

type loadConfig struct {
	clients  int
	files    int
	rate     int
	duration time.Duration
	burst    int
}

type benchClient struct {
	fileID    int64
	subsCount int
	recorder  bool
	conn      *websocket.Conn
	cancel    context.CancelFunc

	// Written only by this client's read loop; read after clientWg.Wait().
	latencies         []int64
	diffBytes         int64
	diffCount         int64
	baselineSnapBytes int64
	rows              map[int64]json.RawMessage
}

func runLoad(ctx context.Context, baseURL, dsn string, pool *pgxpool.Pool, cfg loadConfig) error {
	fmt.Printf("\n=== Experiment 1: Multiplexing & Coalescing ===\n")
	fmt.Printf("clients=%d across files=%d, workers=8, coalesce=15ms, dsn=%s\n", cfg.clients, cfg.files, dsn)

	// Make sure files 1..files exist (seeded DB has 1..4).
	for i := 1; i <= cfg.files; i++ {
		if _, err := pool.Exec(ctx,
			`INSERT INTO files (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`,
			i, fmt.Sprintf("bench-file-%d.md", i),
		); err != nil {
			return fmt.Errorf("ensure file %d: %w", i, err)
		}
	}
	// Remove any leftovers from prior benchmark runs.
	if _, err := pool.Exec(ctx, `DELETE FROM comments WHERE author = 'bench'`); err != nil {
		return fmt.Errorf("cleanup bench comments: %w", err)
	}
	time.Sleep(200 * time.Millisecond)

	counts := make(map[int64]int)
	for i := 0; i < cfg.clients; i++ {
		f := int64(1 + i%cfg.files)
		counts[f]++
	}

	wsURL := wsURLFor(baseURL)
	clients := make([]*benchClient, 0, cfg.clients)
	var readyCount atomic.Int64
	var clientWG sync.WaitGroup
	var globalDiffs, globalBytes, globalUpserts, globalResyncs atomic.Int64

	for i := 0; i < cfg.clients; i++ {
		fileID := int64(1 + i%cfg.files)
		cctx, cancel := context.WithCancel(ctx)
		conn, _, err := websocket.Dial(cctx, wsURL, nil)
		if err != nil {
			cancel()
			for _, c := range clients {
				c.cancel()
			}
			clientWG.Wait()
			return fmt.Errorf("dial client %d: %w", i, err)
		}
		sub, _ := json.Marshal(map[string]any{
			"type":   "sub",
			"sub_id": "bench",
			"query":  "comments_by_file",
			"params": map[string]any{"file_id": fileID},
		})
		if err := conn.Write(cctx, websocket.MessageText, sub); err != nil {
			cancel()
			conn.CloseNow()
			for _, c := range clients {
				c.cancel()
			}
			clientWG.Wait()
			return fmt.Errorf("subscribe client %d: %w", i, err)
		}

		bc := &benchClient{
			fileID:    fileID,
			subsCount: counts[fileID],
			recorder:  i < cfg.files,
			conn:      conn,
			cancel:    cancel,
		}
		if bc.recorder {
			bc.rows = make(map[int64]json.RawMessage)
		}
		clients = append(clients, bc)

		clientWG.Add(1)
		go func(bc *benchClient) {
			defer clientWG.Done()
			defer conn.CloseNow()
			defer cancel()
			first := true
			for {
				typ, data, err := conn.Read(cctx)
				if err != nil {
					return
				}
				if typ != websocket.MessageText {
					continue
				}
				var msg wsMsg
				if err := json.Unmarshal(data, &msg); err != nil {
					continue
				}
				switch msg.Type {
				case "snapshot":
					if bc.recorder {
						bc.rows = make(map[int64]json.RawMessage, len(msg.Rows))
						for _, raw := range msg.Rows {
							var r struct {
								ID int64 `json:"id"`
							}
							if json.Unmarshal(raw, &r) == nil {
								bc.rows[r.ID] = append(json.RawMessage(nil), raw...)
							}
						}
					}
					if first {
						first = false
						readyCount.Add(1)
					}
				case "diff":
					globalDiffs.Add(1)
					globalBytes.Add(int64(len(data)))
					bc.diffCount++
					bc.diffBytes += int64(len(data))
					for _, raw := range msg.Upserts {
						globalUpserts.Add(1)
						var r dbRow
						if json.Unmarshal(raw, &r) == nil {
							if ts, ok := parseTimestamp(r.Body); ok {
								lat := time.Since(time.Unix(0, ts)).Nanoseconds()
								if lat >= 0 {
									bc.latencies = append(bc.latencies, lat)
								}
							}
							if bc.recorder {
								bc.rows[r.ID] = append(json.RawMessage(nil), raw...)
							}
						}
					}
					for _, id := range msg.Deletes {
						if bc.recorder {
							delete(bc.rows, id)
						}
					}
					if bc.recorder && len(bc.rows) > 0 {
						bc.baselineSnapBytes += fullSnapshotLen(bc.rows)
					}
				case "resync_required":
					globalResyncs.Add(1)
				}
			}
		}(bc)
	}

	// Wait for initial snapshots.
	readyDeadline := time.Now().Add(15 * time.Second)
	for readyCount.Load() < int64(cfg.clients) {
		if time.Now().After(readyDeadline) {
			return fmt.Errorf("only %d/%d clients received initial snapshot", readyCount.Load(), cfg.clients)
		}
		time.Sleep(20 * time.Millisecond)
	}

	m0, err := getMetrics(baseURL)
	if err != nil {
		return fmt.Errorf("metrics baseline: %w", err)
	}

	// Wait for all expected upsert deliveries and all queued diffs to be read.
	settle := func(expectedUpserts int64, timeout time.Duration) error {
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if globalUpserts.Load() >= expectedUpserts {
				m, err := getMetrics(baseURL)
				if err == nil && m.DiffsSent == globalDiffs.Load() {
					time.Sleep(20 * time.Millisecond)
					m2, err2 := getMetrics(baseURL)
					if err2 == nil && globalUpserts.Load() == expectedUpserts && m2.DiffsSent == globalDiffs.Load() {
						return nil
					}
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		m, _ := getMetrics(baseURL)
		return fmt.Errorf("settle timeout: upserts=%d/%d diffsReceived=%d diffsSentMetric=%d",
			globalUpserts.Load(), expectedUpserts, globalDiffs.Load(), m.DiffsSent)
	}

	steadyWrites := int(float64(cfg.rate) * cfg.duration.Seconds())
	period := time.Second / time.Duration(cfg.rate)
	steadyPerFile := make(map[int64]int64)
	burstPerFile := make(map[int64]int64)

	var seq int
	insert := func(fileID int64) error {
		seq++
		body := fmt.Sprintf("bench seq=%d ts=%d", seq, time.Now().UnixNano())
		_, err := pool.Exec(ctx,
			`INSERT INTO comments (file_id, author, body) VALUES ($1, 'bench', $2)`, fileID, body)
		return err
	}

	steadyStart := time.Now()
	for i := 0; i < steadyWrites; i++ {
		target := steadyStart.Add(time.Duration(i) * period)
		if d := time.Until(target); d > 0 {
			time.Sleep(d)
		}
		f := int64(1 + i%cfg.files)
		if err := insert(f); err != nil {
			return fmt.Errorf("steady insert: %w", err)
		}
		steadyPerFile[f]++
	}
	steadyElapsed := time.Since(steadyStart)

	var expectedSteadyUpserts int64
	for f, n := range steadyPerFile {
		expectedSteadyUpserts += n * int64(counts[f])
	}
	if err := settle(expectedSteadyUpserts, 10*time.Second); err != nil {
		return fmt.Errorf("after steady phase: %w", err)
	}
	m1, err := getMetrics(baseURL)
	if err != nil {
		return err
	}

	burstStart := time.Now()
	for i := 0; i < cfg.burst; i++ {
		f := int64(1 + i%cfg.files)
		if err := insert(f); err != nil {
			return fmt.Errorf("burst insert: %w", err)
		}
		burstPerFile[f]++
	}
	burstElapsed := time.Since(burstStart)

	var expectedBurstUpserts int64
	for f, n := range burstPerFile {
		expectedBurstUpserts += n * int64(counts[f])
	}
	if err := settle(expectedSteadyUpserts+expectedBurstUpserts, 10*time.Second); err != nil {
		return fmt.Errorf("after burst phase: %w", err)
	}
	m2, err := getMetrics(baseURL)
	if err != nil {
		return err
	}

	// Stop clients and aggregate their observations.
	for _, bc := range clients {
		bc.cancel()
		bc.conn.CloseNow()
	}
	clientWG.Wait()

	var (
		allLatencies      []int64
		totalDiffBytes    int64
		baselineSnapBytes int64
		totalClientDiffs  int64
		recorderSnapBytes int64
	)
	for _, bc := range clients {
		allLatencies = append(allLatencies, bc.latencies...)
		totalDiffBytes += bc.diffBytes
		totalClientDiffs += bc.diffCount
		if bc.recorder {
			baselineSnapBytes += bc.baselineSnapBytes * int64(bc.subsCount)
			recorderSnapBytes += bc.baselineSnapBytes
		}
	}
	_ = recorderSnapBytes

	// Cleanup benchmark rows (after clients disconnected).
	if _, err := pool.Exec(ctx, `DELETE FROM comments WHERE author = 'bench'`); err != nil {
		fmt.Printf("warning: cleanup bench comments: %v\n", err)
	}

	// ---- Experiment 1 report ----
	totalWrites := steadyWrites + cfg.burst
	totalSteadyDB := m1.DBQueries - m0.DBQueries
	totalBurstDB := m2.DBQueries - m1.DBQueries
	totalDB := m2.DBQueries - m0.DBQueries
	totalWAL := m2.WalEvents - m0.WalEvents
	totalDiffs := m2.DiffsSent - m0.DiffsSent
	totalBytes := m2.BytesSent - m0.BytesSent
	totalResyncs := m2.Resyncs - m0.Resyncs

	activeElapsed := steadyElapsed + burstElapsed
	baselineSteady := int64(2000 * steadyElapsed.Seconds())
	baselineBurst := int64(2000 * burstElapsed.Seconds())
	baselineTotal := int64(2000 * activeElapsed.Seconds())

	fmt.Printf("steady: %d writes in %.2fs (target %d/s)\n", steadyWrites, steadyElapsed.Seconds(), cfg.rate)
	fmt.Printf("  actual DB queries: %d (%.1f QPS) vs naive polling baseline %d (2000 QPS) -> %.1fx fewer\n",
		totalSteadyDB, float64(totalSteadyDB)/steadyElapsed.Seconds(), baselineSteady,
		safeRatio(float64(baselineSteady), float64(totalSteadyDB)))
	fmt.Printf("burst: %d writes in %.1fms\n", cfg.burst, float64(burstElapsed.Microseconds())/1000)
	fmt.Printf("  actual DB queries during burst: %d (vs %d at 2000 polling QPS)\n", totalBurstDB, baselineBurst)
	fmt.Printf("total: %d writes in %.2fs; DB queries=%d (%.1f QPS) vs baseline=%d (2000 QPS) -> %.1fx fewer\n",
		totalWrites, activeElapsed.Seconds(), totalDB, float64(totalDB)/activeElapsed.Seconds(), baselineTotal,
		safeRatio(float64(baselineTotal), float64(totalDB)))
	fmt.Printf("wal_events=%d diffs_sent=%d resyncs=%d\n", totalWAL, totalDiffs, totalResyncs)

	avgDiff := float64(0)
	if totalClientDiffs > 0 {
		avgDiff = float64(totalDiffBytes) / float64(totalClientDiffs)
	}
	payloadReduction := 0.0
	if baselineSnapBytes > 0 {
		payloadReduction = (1 - float64(totalBytes)/float64(baselineSnapBytes)) * 100
	}
	fmt.Printf("payload: actual diff bytes=%d (avg frame %.0f B, %d diff frames) vs full-snapshot baseline=%d B -> %.2f%% reduction\n",
		totalBytes, avgDiff, totalClientDiffs, baselineSnapBytes, payloadReduction)
	if totalBytes != totalDiffBytes {
		fmt.Printf("  (client-observed diff bytes=%d)\n", totalDiffBytes)
	}
	if totalResyncs != 0 || globalResyncs.Load() != 0 {
		fmt.Printf("warning: resyncs metric=%d clientObserved=%d\n", totalResyncs, globalResyncs.Load())
	}

	// ---- Experiment 2 report ----
	fmt.Printf("\n=== Experiment 2: End-to-End Latency (write timestamp -> WS receive) ===\n")
	sort.Slice(allLatencies, func(i, j int) bool { return allLatencies[i] < allLatencies[j] })
	fmt.Printf("samples=%d across %d clients\n", len(allLatencies), cfg.clients)
	if len(allLatencies) > 0 {
		fmt.Printf("p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms\n",
			percentileMS(allLatencies, 50),
			percentileMS(allLatencies, 95),
			percentileMS(allLatencies, 99),
			float64(allLatencies[len(allLatencies)-1])/1e6)
	}

	return nil
}

func safeRatio(a, b float64) float64 {
	if b == 0 {
		return 0
	}
	return a / b
}

func percentileMS(sortedNanos []int64, p float64) float64 {
	if len(sortedNanos) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100*float64(len(sortedNanos)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sortedNanos) {
		idx = len(sortedNanos) - 1
	}
	return float64(sortedNanos[idx]) / 1e6
}

func parseTimestamp(body string) (int64, bool) {
	i := strings.Index(body, "ts=")
	if i < 0 {
		return 0, false
	}
	s := body[i+3:]
	if j := strings.IndexAny(s, " "); j >= 0 {
		s = s[:j]
	}
	ts, err := strconv.ParseInt(s, 10, 64)
	return ts, err == nil
}

// fullSnapshotLen approximates the serialized size of a full snapshot message
// containing all rows currently in the recorder's feed.
func fullSnapshotLen(rows map[int64]json.RawMessage) int64 {
	ids := make([]int64, 0, len(rows))
	for id := range rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	ordered := make([]json.RawMessage, 0, len(ids))
	for _, id := range ids {
		ordered = append(ordered, rows[id])
	}
	b, _ := json.Marshal(struct {
		Type       string            `json:"type"`
		SubID      string            `json:"sub_id"`
		Version    uint64            `json:"version"`
		ServerTime string            `json:"server_time"`
		Rows       []json.RawMessage `json:"rows"`
	}{
		Type: "snapshot", SubID: "bench", Version: 0,
		ServerTime: "2026-01-01T00:00:00.000000000Z", Rows: ordered,
	})
	return int64(len(b))
}

// ---------- Experiment 3: crash recovery ----------

func runRecovery(ctx context.Context, pool *pgxpool.Pool, srv *serverProc, baseURL string) error {
	fmt.Printf("\n=== Experiment 3: Crash Recovery (kill -9 -> 50 writes while down -> restart) ===\n")

	// Start clean for any rows from a previous recovery run.
	if _, err := pool.Exec(ctx, `DELETE FROM comments WHERE author = 'recovery'`); err != nil {
		return err
	}
	time.Sleep(250 * time.Millisecond)

	const (
		subscribers = 10
		addedRows   = 50
		fileID      = int64(1)
	)

	var initialConns []*websocket.Conn
	var initialRows map[int64]dbRow
	for i := 0; i < subscribers; i++ {
		conn, rows, err := subscribeSnapshot(ctx, baseURL, fileID)
		if err != nil {
			return fmt.Errorf("initial subscriber %d: %w", i, err)
		}
		initialConns = append(initialConns, conn)
		if i == 0 {
			initialRows = rows
		} else if !rowsEqual(initialRows, rows) {
			return fmt.Errorf("initial subscribers disagree on snapshot")
		}
	}
	initialCount := len(initialRows)
	fmt.Printf("started %d subscribers on comments_by_file(1); initial snapshot rows=%d\n", subscribers, initialCount)

	pid := 0
	if srv.cmd != nil && srv.cmd.Process != nil {
		pid = srv.cmd.Process.Pid
	}
	srv.kill9()
	for _, c := range initialConns {
		c.CloseNow()
	}
	fmt.Printf("kill -9 server pid=%d\n", pid)

	for i := 0; i < addedRows; i++ {
		if _, err := pool.Exec(ctx,
			`INSERT INTO comments (file_id, author, body) VALUES (1, 'recovery', $1)`,
			fmt.Sprintf("recovery row %02d", i),
		); err != nil {
			return fmt.Errorf("insert recovery row %d: %w", i, err)
		}
	}
	fmt.Printf("inserted %d rows while server was down\n", addedRows)

	slotWaitStart := time.Now()
	for {
		var active bool
		err := pool.QueryRow(ctx,
			`SELECT active FROM pg_replication_slots WHERE slot_name = 'livegraph_slot'`,
		).Scan(&active)
		if err != nil {
			return fmt.Errorf("query replication slot: %w", err)
		}
		if !active {
			break
		}
		if time.Since(slotWaitStart) > 5*time.Second {
			return fmt.Errorf("replication slot still active after 5s")
		}
		time.Sleep(25 * time.Millisecond)
	}
	fmt.Printf("replication slot released after %s\n", time.Since(slotWaitStart).Round(time.Millisecond))

	if err := srv.start(); err != nil {
		return fmt.Errorf("restart server: %w", err)
	}
	if err := srv.waitReady(10 * time.Second); err != nil {
		return err
	}
	restartAt := time.Now()
	fmt.Printf("restarted server pid=%d (log %s)\n", srv.cmd.Process.Pid, srv.logPath)

	// The restarted process has fresh metrics; wait until the tailer has replayed
	// the 50 transactions that were committed while it was down.
	var m metricsResp
	for {
		var err error
		m, err = getMetrics(baseURL)
		if err == nil && m.WalEvents >= addedRows {
			break
		}
		if time.Since(restartAt) > 10*time.Second {
			return fmt.Errorf("timeout waiting for WAL replay: wal_events=%d want>=%d", m.WalEvents, addedRows)
		}
		time.Sleep(20 * time.Millisecond)
	}
	fmt.Printf("WAL replay caught up in %s: wal_events=%d (>=%d)\n",
		time.Since(restartAt).Round(time.Millisecond), m.WalEvents, addedRows)

	dbRows, err := loadFileComments(ctx, pool, fileID)
	if err != nil {
		return err
	}

	var reconnConns []*websocket.Conn
	matched := 0
	for i := 0; i < subscribers; i++ {
		conn, rows, err := subscribeSnapshot(ctx, baseURL, fileID)
		if err != nil {
			return fmt.Errorf("reconnect subscriber %d: %w", i, err)
		}
		reconnConns = append(reconnConns, conn)
		if !rowsEqual(dbRows, rows) {
			return fmt.Errorf("client %d snapshot differs from Postgres: client=%d db=%d", i, len(rows), len(dbRows))
		}
		matched = len(rows)
	}
	for _, c := range reconnConns {
		c.CloseNow()
	}

	expected := initialCount + addedRows
	if matched != expected {
		return fmt.Errorf("expected %d rows, matched %d", expected, matched)
	}
	if len(dbRows) != expected {
		return fmt.Errorf("Postgres has %d rows, expected %d", len(dbRows), expected)
	}
	fmt.Printf("reconnected %d clients; snapshot matches Postgres row-for-row: %d/%d rows (0 missed)\n",
		subscribers, matched, expected)

	if _, err := pool.Exec(ctx, `DELETE FROM comments WHERE author = 'recovery'`); err != nil {
		return fmt.Errorf("cleanup recovery rows: %w", err)
	}
	return nil
}

func subscribeSnapshot(ctx context.Context, baseURL string, fileID int64) (*websocket.Conn, map[int64]dbRow, error) {
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(dialCtx, wsURLFor(baseURL), nil)
	if err != nil {
		return nil, nil, err
	}
	writeCtx, cancelWrite := context.WithTimeout(ctx, 5*time.Second)
	sub, _ := json.Marshal(map[string]any{
		"type":   "sub",
		"sub_id": "s1",
		"query":  "comments_by_file",
		"params": map[string]any{"file_id": fileID},
	})
	err = conn.Write(writeCtx, websocket.MessageText, sub)
	cancelWrite()
	if err != nil {
		conn.CloseNow()
		return nil, nil, err
	}
	readCtx, cancelRead := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRead()
	for {
		typ, data, err := conn.Read(readCtx)
		if err != nil {
			conn.CloseNow()
			return nil, nil, err
		}
		if typ != websocket.MessageText {
			continue
		}
		var msg wsMsg
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}
		if msg.Type != "snapshot" {
			continue
		}
		rows := make(map[int64]dbRow, len(msg.Rows))
		for _, raw := range msg.Rows {
			var r dbRow
			if err := json.Unmarshal(raw, &r); err != nil {
				conn.CloseNow()
				return nil, nil, err
			}
			rows[r.ID] = r
		}
		return conn, rows, nil
	}
}

func loadFileComments(ctx context.Context, pool *pgxpool.Pool, fileID int64) (map[int64]dbRow, error) {
	rows, err := pool.Query(ctx,
		`SELECT id, author, body, resolved FROM comments WHERE file_id = $1 ORDER BY id`, fileID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]dbRow)
	for rows.Next() {
		var r dbRow
		if err := rows.Scan(&r.ID, &r.Author, &r.Body, &r.Resolved); err != nil {
			return nil, err
		}
		out[r.ID] = r
	}
	return out, rows.Err()
}

func rowsEqual(a, b map[int64]dbRow) bool {
	if len(a) != len(b) {
		return false
	}
	for id, ra := range a {
		rb, ok := b[id]
		if !ok || ra != rb {
			return false
		}
	}
	return true
}

func wsURLFor(baseURL string) string {
	u := strings.TrimRight(baseURL, "/")
	switch {
	case strings.HasPrefix(u, "https://"):
		return "wss://" + strings.TrimPrefix(u, "https://") + "/ws"
	case strings.HasPrefix(u, "http://"):
		return "ws://" + strings.TrimPrefix(u, "http://") + "/ws"
	default:
		return "ws://" + u + "/ws"
	}
}
