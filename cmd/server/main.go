package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/maxwellalexander1/mini-livegraph/internal/hub"
	"github.com/maxwellalexander1/mini-livegraph/internal/wal"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://livegraph:livegraph@localhost:5433/livegraph?sslmode=disable"
	}
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8080"
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatalf("pgxpool: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("ping postgres: %v", err)
	}

	h := hub.New(makeLoader(pool))
	h.Start(ctx, 8)

	tailer := wal.New(wal.Config{
		ConnString:     dsn,
		CheckpointFile: "checkpoint.lsn",
	})
	if err := tailer.Connect(ctx); err != nil {
		log.Fatalf("tailer connect: %v", err)
	}
	defer tailer.Close(context.Background())

	// Pump committed WAL invalidations into the hub's dirty set.
	go func() {
		for {
			select {
			case ev := <-tailer.Events:
				h.Metrics.WalEvents.Add(1)
				marked := h.Invalidate(ev.Topics...)
				fmt.Printf("[wal] topics=%v -> %v\n", ev.Topics, marked)
			case <-ctx.Done():
				return
			}
		}
	}()

	tailerErr := make(chan error, 1)
	go func() { tailerErr <- tailer.Run(ctx) }()

	srv := &http.Server{
		Addr:    addr,
		Handler: newMux(h, pool),
	}
	go func() {
		log.Printf("listening on http://localhost%s", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http server: %v", err)
			stop()
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-tailerErr:
		if err != nil && ctx.Err() == nil {
			log.Printf("tailer stopped: %v", err)
			stop()
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	h.Wait()
}

// makeLoader maps each QueryKind to a SQL SELECT returning row-id -> row JSON.
func makeLoader(pool *pgxpool.Pool) hub.LoadFunc {
	return func(ctx context.Context, kind hub.QueryKind, fileID int64) (map[int64]json.RawMessage, error) {
		var (
			sql  string
			args []any
		)
		switch kind {
		case hub.QueryCommentsByFile:
			sql = `
				SELECT id, json_build_object(
					'id', id, 'file_id', file_id, 'author', author,
					'body', body, 'resolved', resolved, 'updated_at', updated_at
				)::text
				FROM comments WHERE file_id = $1 ORDER BY id`
			args = []any{fileID}
		case hub.QueryFileDetail:
			sql = `
				SELECT id, json_build_object(
					'id', id, 'name', name, 'updated_at', updated_at
				)::text
				FROM files WHERE id = $1`
			args = []any{fileID}
		case hub.QueryAllFiles:
			sql = `
				SELECT id, json_build_object(
					'id', id, 'name', name, 'updated_at', updated_at
				)::text
				FROM files ORDER BY id`
		default:
			return nil, fmt.Errorf("unknown query kind %q", kind)
		}

		rows, err := pool.Query(ctx, sql, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		out := make(map[int64]json.RawMessage)
		for rows.Next() {
			var (
				id  int64
				raw []byte
			)
			if err := rows.Scan(&id, &raw); err != nil {
				return nil, err
			}
			out[id] = json.RawMessage(append([]byte(nil), raw...))
		}
		return out, rows.Err()
	}
}

func newMux(h *hub.Hub, pool *pgxpool.Pool) *http.ServeMux {
	mux := http.NewServeMux()
	var clientSeq atomic.Uint64
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		handleWS(h, &clientSeq, w, r)
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, h.Metrics.Snapshot())
	})
	mux.HandleFunc("/api/insert", handleInsert(pool))
	mux.HandleFunc("/api/update", handleUpdate(pool))
	mux.HandleFunc("/api/delete", handleDelete(pool))
	mux.HandleFunc("/api/burst", handleBurst(pool))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		http.ServeFile(w, r, "web/index.html")
	})
	return mux
}

type clientMsg struct {
	Type   string          `json:"type"`
	SubID  string          `json:"sub_id"`
	Query  string          `json:"query"`
	Params json.RawMessage `json:"params"`
}

type subSpec struct {
	kind   hub.QueryKind
	fileID int64
}

func parseQuery(query string, params json.RawMessage) (hub.QueryKind, int64, error) {
	kind := hub.QueryKind(query)
	switch kind {
	case hub.QueryCommentsByFile, hub.QueryFileDetail:
		var p struct {
			FileID int64 `json:"file_id"`
		}
		if len(params) > 0 {
			if err := json.Unmarshal(params, &p); err != nil {
				return "", 0, fmt.Errorf("params: %w", err)
			}
		}
		if p.FileID <= 0 {
			return "", 0, fmt.Errorf("file_id is required for %s", kind)
		}
		return kind, p.FileID, nil
	case hub.QueryAllFiles:
		return hub.QueryAllFiles, 0, nil
	default:
		return "", 0, fmt.Errorf("unknown query %q", query)
	}
}

func handleWS(h *hub.Hub, clientSeq *atomic.Uint64, w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		log.Printf("[ws] accept: %v", err)
		return
	}

	clientID := fmt.Sprintf("c%d", clientSeq.Add(1))
	c := h.AddClient(clientID)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer h.RemoveClient(clientID)
	defer conn.Close(websocket.StatusNormalClosure, "")

	go func() {
		writePump(ctx, conn, c, h.Metrics)
		cancel()
	}()

	subs := make(map[string]subSpec)
	for {
		typ, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if typ != websocket.MessageText {
			continue
		}
		var msg clientMsg
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}

		switch msg.Type {
		case "sub":
			kind, fileID, err := parseQuery(msg.Query, msg.Params)
			if err != nil {
				log.Printf("[ws] %s bad sub: %v", clientID, err)
				continue
			}
			subID := msg.SubID
			if subID == "" {
				subID = "default"
			}
			// Replacing an existing sub_id with a different query? Clean up old.
			if old, ok := subs[subID]; ok && (old.kind != kind || old.fileID != fileID) {
				h.Unsubscribe(clientID, old.kind, old.fileID)
			}
			subs[subID] = subSpec{kind: kind, fileID: fileID}
			if err := h.Subscribe(ctx, clientID, subID, kind, fileID); err != nil {
				log.Printf("[ws] %s subscribe %s: %v", clientID, msg.Query, err)
			}

		case "unsub":
			spec, ok := subs[msg.SubID]
			if !ok && msg.Query != "" {
				if kind, fileID, err := parseQuery(msg.Query, msg.Params); err == nil {
					spec, ok = subSpec{kind: kind, fileID: fileID}, true
				}
			}
			if ok {
				h.Unsubscribe(clientID, spec.kind, spec.fileID)
				delete(subs, msg.SubID)
			}
		}
	}
}

// writePump is the only goroutine that writes to the WebSocket. It forwards
// messages from the client's bounded Send queue and, if the queue overran,
// asks the client to resync once the backlog has drained.
func writePump(ctx context.Context, conn *websocket.Conn, c *hub.Client, metrics *hub.Metrics) {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	resyncSent := false
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-c.Send:
			if !ok {
				return
			}
			if err := conn.Write(ctx, websocket.MessageText, msg); err != nil {
				return
			}
		case <-ticker.C:
			if c.Overrun.Load() {
				if !resyncSent && len(c.Send) == 0 {
					resync, _ := json.Marshal(map[string]any{
						"type":        "resync_required",
						"server_time": time.Now().UTC().Format(time.RFC3339Nano),
					})
					if err := conn.Write(ctx, websocket.MessageText, resync); err != nil {
						return
					}
					metrics.Resyncs.Add(1)
					resyncSent = true
				}
			} else {
				resyncSent = false
			}
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func handleInsert(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		body := "live comment " + time.Now().Format("15:04:05.000")
		var id int64
		err := pool.QueryRow(r.Context(),
			`INSERT INTO comments (file_id, author, body) VALUES (1, 'demo', $1) RETURNING id`,
			body,
		).Scan(&id)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "id": id})
	}
}

func handleUpdate(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var id int64
		err := pool.QueryRow(r.Context(), `
			UPDATE comments
			SET resolved = NOT resolved,
			    body = body || ' (edited)',
			    updated_at = now()
			WHERE id = (SELECT id FROM comments WHERE file_id = 1 ORDER BY id DESC LIMIT 1)
			RETURNING id`,
		).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			writeJSON(w, http.StatusOK, map[string]any{"ok": false, "reason": "no comments for file 1"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "id": id})
	}
}

func handleDelete(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var id int64
		err := pool.QueryRow(r.Context(), `
			DELETE FROM comments
			WHERE id = (SELECT id FROM comments WHERE file_id = 1 ORDER BY id DESC LIMIT 1)
			RETURNING id`,
		).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			writeJSON(w, http.StatusOK, map[string]any{"ok": false, "reason": "no comments for file 1"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "id": id})
	}
}

func handleBurst(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		const writes = 50
		stamp := time.Now().Format("15:04:05.000")
		for i := 0; i < writes; i++ {
			if _, err := pool.Exec(r.Context(),
				`INSERT INTO comments (file_id, author, body) VALUES (1, 'burst', $1)`,
				fmt.Sprintf("burst %02d @ %s", i, stamp),
			); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error(), "done": i})
				return
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "writes": writes})
	}
}
