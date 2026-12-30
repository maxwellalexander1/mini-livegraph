package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// clientSendBuffer bounds per-client queued messages. A client that cannot
	// keep up overruns and is later told to resync instead of blocking fan-out.
	clientSendBuffer = 64
	coalesceInterval = 15 * time.Millisecond
	defaultWorkers   = 8
	jobQueueSize     = 1024
)

// QueryKey uniquely identifies a registered query (kind + parameters), e.g.
// "comments_by_file:42" or "all_files".
type QueryKey string

// QueryKind identifies the shape of a query.
type QueryKind string

const (
	QueryCommentsByFile QueryKind = "comments_by_file"
	QueryFileDetail     QueryKind = "file_detail"
	QueryAllFiles       QueryKind = "all_files"
)

// QueryState is the shared state for one distinct QueryKey. Any number of
// clients can be subscribed to the same QueryState.
type QueryState struct {
	Kind QueryKind
	// FileID is the parameter for file-scoped queries (0 for all_files).
	FileID int64

	// Subscribers maps clientID -> sub_id (the client's subscription label).
	Subscribers map[string]string

	// LastResult is the most recently computed result, keyed by row id.
	LastResult map[int64]json.RawMessage
	// Version increments each time a result is published.
	Version uint64
	// Dirty marks that an invalidated topic requires a re-query.
	Dirty bool

	// inFlight prevents concurrent reloads of the same query.
	inFlight bool
}

// Client is a connected consumer (usually one WebSocket).
type Client struct {
	ID string
	// Send is the bounded queue of serialized messages to send to the client.
	Send chan []byte
	// Subscriptions holds the QueryKeys this client is subscribed to.
	Subscriptions map[QueryKey]struct{}
	// Overrun is set when Send is full. While set, further messages for this
	// client are dropped and the writer tells the client to resync.
	Overrun atomic.Bool
}

// LoadFunc executes one query and returns its rows keyed by row id.
// It runs outside the hub lock.
type LoadFunc func(ctx context.Context, kind QueryKind, fileID int64) (map[int64]json.RawMessage, error)

// Hub owns the shared query registry, the inverted topic index, connected
// clients, the coalescer and the reload worker pool.
type Hub struct {
	mu sync.RWMutex

	// queries maps a QueryKey to its shared state.
	queries map[QueryKey]*QueryState

	// topicIndex is the inverted index: topic -> set of QueryKeys watching it.
	// Topic lookups are O(1).
	topicIndex map[string]map[QueryKey]struct{}

	// clients maps client ID -> Client.
	clients map[string]*Client

	// dirty is the deduplicated set of QueryKeys needing a re-query.
	dirty map[QueryKey]struct{}

	loader LoadFunc
	jobs   chan QueryKey
	wg     sync.WaitGroup

	// Metrics holds atomic counters exposed at /metrics.
	Metrics *Metrics
}

// New creates an empty Hub using loader for all SQL queries.
func New(loader LoadFunc) *Hub {
	return &Hub{
		queries:    make(map[QueryKey]*QueryState),
		topicIndex: make(map[string]map[QueryKey]struct{}),
		clients:    make(map[string]*Client),
		dirty:      make(map[QueryKey]struct{}),
		loader:     loader,
		jobs:       make(chan QueryKey, jobQueueSize),
		Metrics:    &Metrics{},
	}
}

// Start launches the coalescer loop and a fixed pool of workers. They stop
// when ctx is canceled; Wait blocks until they have exited.
func (h *Hub) Start(ctx context.Context, workers int) {
	if workers <= 0 {
		workers = defaultWorkers
	}
	h.wg.Add(workers + 1)
	for i := 0; i < workers; i++ {
		go func() {
			defer h.wg.Done()
			h.worker(ctx)
		}()
	}
	go func() {
		defer h.wg.Done()
		h.coalescer(ctx)
	}()
}

// Wait blocks until the coalescer and workers have stopped.
func (h *Hub) Wait() {
	h.wg.Wait()
}

// AddClient registers a new client with a bounded send queue. If a client with
// the same ID already exists, it is returned unchanged.
func (h *Hub) AddClient(id string) *Client {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c, ok := h.clients[id]; ok {
		return c
	}
	c := &Client{
		ID:            id,
		Send:          make(chan []byte, clientSendBuffer),
		Subscriptions: make(map[QueryKey]struct{}),
	}
	h.clients[id] = c
	return c
}

// makeQueryKey builds the canonical key for a query.
func makeQueryKey(kind QueryKind, fileID int64) QueryKey {
	switch kind {
	case QueryAllFiles:
		return QueryKey(kind)
	default:
		return QueryKey(fmt.Sprintf("%s:%d", kind, fileID))
	}
}

// topicsFor returns the topics a query watches.
func topicsFor(kind QueryKind, fileID int64) []string {
	switch kind {
	case QueryCommentsByFile:
		return []string{fmt.Sprintf("comments:file_id=%d", fileID)}
	case QueryFileDetail:
		return []string{fmt.Sprintf("files:id=%d", fileID)}
	case QueryAllFiles:
		return []string{"files:*"}
	default:
		return nil
	}
}

// Subscribe registers clientID as a subscriber to a query. If the query is
// new, it is inserted into the inverted topic index BEFORE the initial SELECT
// runs, so any WAL invalidation that arrives while that SELECT is in flight
// finds the query and marks it Dirty. The result is stored without clearing
// Dirty, guaranteeing a follow-up re-query catches changes that raced with
// the initial snapshot.
func (h *Hub) Subscribe(ctx context.Context, clientID, subID string, kind QueryKind, fileID int64) error {
	key := makeQueryKey(kind, fileID)

	h.mu.Lock()
	qs, exists := h.queries[key]
	if !exists {
		qs = &QueryState{
			Kind:        kind,
			FileID:      fileID,
			Subscribers: make(map[string]string),
			LastResult:  make(map[int64]json.RawMessage),
			inFlight:    true, // this goroutine performs the initial load
		}
		h.queries[key] = qs
		for _, topic := range topicsFor(kind, fileID) {
			set := h.topicIndex[topic]
			if set == nil {
				set = make(map[QueryKey]struct{})
				h.topicIndex[topic] = set
			}
			set[key] = struct{}{}
		}
	}
	qs.Subscribers[clientID] = subID
	if c := h.clients[clientID]; c != nil {
		c.Subscriptions[key] = struct{}{}
		// A (re)subscribing client is starting a fresh sync.
		c.Overrun.Store(false)
	}

	if exists {
		// Existing query: get a snapshot of the current result if one has
		// been published. If the first load is still in flight, that loader
		// will broadcast the snapshot to every subscriber when it finishes.
		if qs.Version > 0 {
			h.sendSnapshotLocked(clientID, subID, qs)
		}
		h.mu.Unlock()
		return nil
	}
	h.mu.Unlock()

	h.Metrics.DBQueries.Add(1)
	result, err := h.loader(ctx, kind, fileID)

	h.mu.Lock()
	defer h.mu.Unlock()
	qs = h.queries[key]
	if qs == nil {
		// Last subscriber left while the initial load was running.
		return nil
	}
	if err != nil {
		qs.inFlight = false
		h.unsubscribeLocked(clientID, key)
		if rem := h.queries[key]; rem != nil {
			rem.Dirty = true
			h.dirty[key] = struct{}{}
		}
		return fmt.Errorf("initial load %s: %w", key, err)
	}

	qs.LastResult = result
	qs.Version++
	qs.inFlight = false
	for cid, sid := range qs.Subscribers {
		h.sendSnapshotLocked(cid, sid, qs)
	}
	// Deliberately do NOT reset qs.Dirty here: if an invalidation landed while
	// load was running, it set Dirty=true and a re-query is still owed.
	if qs.Dirty {
		h.dirty[key] = struct{}{}
	}
	return nil
}

// Unsubscribe removes clientID from a query. When the last subscriber leaves,
// the QueryKey is removed from queries and from every topic index set.
func (h *Hub) Unsubscribe(clientID string, kind QueryKind, fileID int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.unsubscribeLocked(clientID, makeQueryKey(kind, fileID))
}

// RemoveClient detaches a client, unsubscribing it from every query it watched
// and closing its send queue. The client's writer should drain remaining
// messages before exiting.
func (h *Hub) RemoveClient(clientID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.clients[clientID]
	if c == nil {
		return
	}
	for key := range c.Subscriptions {
		h.unsubscribeLocked(clientID, key)
	}
	delete(h.clients, clientID)
	close(c.Send)
}

// unsubscribeLocked removes one client from one query and prunes the query
// and its topic index entries when the subscriber set becomes empty.
// Caller must hold h.mu.
func (h *Hub) unsubscribeLocked(clientID string, key QueryKey) {
	if c := h.clients[clientID]; c != nil {
		delete(c.Subscriptions, key)
	}
	qs := h.queries[key]
	if qs == nil {
		return
	}
	delete(qs.Subscribers, clientID)
	if len(qs.Subscribers) > 0 {
		return
	}
	delete(h.queries, key)
	delete(h.dirty, key)
	for _, topic := range topicsFor(qs.Kind, qs.FileID) {
		set := h.topicIndex[topic]
		if set == nil {
			continue
		}
		delete(set, key)
		if len(set) == 0 {
			delete(h.topicIndex, topic)
		}
	}
}

// Invalidate marks every query watching any of the given topics as Dirty and
// adds those QueryKeys to the deduplicated dirty set. It matches both exact
// topics and table wildcards (e.g. files:*).
func (h *Hub) Invalidate(topics ...string) []QueryKey {
	h.mu.Lock()
	defer h.mu.Unlock()

	marked := make(map[QueryKey]struct{})
	for _, topic := range topics {
		// Exact match.
		for key := range h.topicIndex[topic] {
			if qs := h.queries[key]; qs != nil {
				qs.Dirty = true
				h.dirty[key] = struct{}{}
				marked[key] = struct{}{}
			}
		}
		// Wildcard match: files:id=5 also matches files:*.
		if i := strings.IndexByte(topic, ':'); i >= 0 {
			wildcard := topic[:i+1] + "*"
			for key := range h.topicIndex[wildcard] {
				if qs := h.queries[key]; qs != nil {
					qs.Dirty = true
					h.dirty[key] = struct{}{}
					marked[key] = struct{}{}
				}
			}
		}
	}

	keys := make([]QueryKey, 0, len(marked))
	for key := range marked {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

// coalescer wakes every coalesceInterval and dispatches dirty keys to the
// worker pool, collapsing bursts of WAL invalidations into one reload.
func (h *Hub) coalescer(ctx context.Context) {
	ticker := time.NewTicker(coalesceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.dispatchDirty(ctx)
		}
	}
}

// dispatchDirty pops ready dirty keys into the worker queue. Keys already in
// flight stay dirty and are retried on a later tick.
func (h *Hub) dispatchDirty(ctx context.Context) {
	var ready []QueryKey

	h.mu.Lock()
	for key := range h.dirty {
		qs := h.queries[key]
		if qs == nil {
			delete(h.dirty, key)
			continue
		}
		if qs.inFlight {
			continue
		}
		qs.inFlight = true
		qs.Dirty = false
		delete(h.dirty, key)
		ready = append(ready, key)
	}
	h.mu.Unlock()

	for i, key := range ready {
		enqueued := false
		select {
		case h.jobs <- key:
			enqueued = true
		case <-ctx.Done():
		default:
		}
		if enqueued {
			continue
		}
		// Queue full or shutting down: put the key back for a later tick.
		h.mu.Lock()
		if qs := h.queries[key]; qs != nil {
			qs.inFlight = false
			qs.Dirty = true
			h.dirty[key] = struct{}{}
		}
		h.mu.Unlock()

		if ctx.Err() != nil {
			// Revert any remaining keys we popped but did not enqueue.
			for _, rest := range ready[i+1:] {
				h.mu.Lock()
				if qs := h.queries[rest]; qs != nil {
					qs.inFlight = false
					qs.Dirty = true
					h.dirty[rest] = struct{}{}
				}
				h.mu.Unlock()
			}
			return
		}
	}
}

// worker consumes QueryKeys from the jobs channel and reloads them.
func (h *Hub) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case key := <-h.jobs:
			h.processQuery(ctx, key)
		}
	}
}

// processQuery runs one SQL SELECT for key and, if the rows changed, fans out
// a diff to every subscriber. It never holds the hub lock during SQL.
func (h *Hub) processQuery(ctx context.Context, key QueryKey) {
	defer func() {
		h.mu.Lock()
		if qs := h.queries[key]; qs != nil {
			qs.inFlight = false
			if qs.Dirty {
				h.dirty[key] = struct{}{}
			}
		}
		h.mu.Unlock()
	}()

	h.mu.RLock()
	qs := h.queries[key]
	if qs == nil || len(qs.Subscribers) == 0 {
		h.mu.RUnlock()
		return
	}
	kind, fileID := qs.Kind, qs.FileID
	oldVersion := qs.Version
	h.mu.RUnlock()

	h.Metrics.DBQueries.Add(1)
	newRows, err := h.loader(ctx, kind, fileID)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		log.Printf("[hub] reload %s failed: %v", key, err)
		h.mu.Lock()
		if qs := h.queries[key]; qs != nil {
			qs.Dirty = true
			h.dirty[key] = struct{}{}
		}
		h.mu.Unlock()
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	qs = h.queries[key]
	if qs == nil {
		return
	}
	if qs.Version != oldVersion {
		// Another result was published while we queried; retry from the new
		// baseline on a later tick.
		qs.Dirty = true
		h.dirty[key] = struct{}{}
		return
	}

	if oldVersion == 0 {
		// No snapshot published yet (e.g. after a failed initial load).
		qs.LastResult = newRows
		qs.Version++
		for cid, sid := range qs.Subscribers {
			h.sendSnapshotLocked(cid, sid, qs)
		}
		return
	}

	upserts, deletes := diffRows(qs.LastResult, newRows)
	if len(upserts) == 0 && len(deletes) == 0 {
		// Nothing actually changed; skip broadcasting.
		return
	}

	qs.LastResult = newRows
	qs.Version++
	version := qs.Version
	now := time.Now().UTC().Format(time.RFC3339Nano)
	for cid, sid := range qs.Subscribers {
		h.sendDiffLocked(cid, sid, version, now, upserts, deletes)
	}
}

// diffRows compares two results keyed by row id. Upserts are rows that are new
// or whose JSON bytes changed; deletes are ids present before but gone now.
func diffRows(oldRows, newRows map[int64]json.RawMessage) ([]json.RawMessage, []int64) {
	upserts := make([]json.RawMessage, 0)
	deletes := make([]int64, 0)

	newIDs := make([]int64, 0, len(newRows))
	for id := range newRows {
		newIDs = append(newIDs, id)
	}
	sort.Slice(newIDs, func(i, j int) bool { return newIDs[i] < newIDs[j] })
	for _, id := range newIDs {
		nv := newRows[id]
		ov, ok := oldRows[id]
		if !ok || !bytes.Equal(ov, nv) {
			upserts = append(upserts, nv)
		}
	}

	for id := range oldRows {
		if _, ok := newRows[id]; !ok {
			deletes = append(deletes, id)
		}
	}
	sort.Slice(deletes, func(i, j int) bool { return deletes[i] < deletes[j] })

	return upserts, deletes
}

type snapshotPayload struct {
	Type       string            `json:"type"`
	SubID      string            `json:"sub_id"`
	Version    uint64            `json:"version"`
	ServerTime string            `json:"server_time"`
	Rows       []json.RawMessage `json:"rows"`
}

type diffPayload struct {
	Type       string            `json:"type"`
	SubID      string            `json:"sub_id"`
	Version    uint64            `json:"version"`
	ServerTime string            `json:"server_time"`
	Upserts    []json.RawMessage `json:"upserts"`
	Deletes    []int64           `json:"deletes"`
}

// sendSnapshotLocked enqueues a snapshot for one subscriber. Caller holds mu.
func (h *Hub) sendSnapshotLocked(clientID, subID string, qs *QueryState) {
	c := h.clients[clientID]
	if c == nil {
		return
	}
	ids := make([]int64, 0, len(qs.LastResult))
	for id := range qs.LastResult {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	rows := make([]json.RawMessage, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, qs.LastResult[id])
	}
	msg, err := json.Marshal(snapshotPayload{
		Type:       "snapshot",
		SubID:      subID,
		Version:    qs.Version,
		ServerTime: time.Now().UTC().Format(time.RFC3339Nano),
		Rows:       rows,
	})
	if err != nil {
		return
	}
	h.trySendLocked(c, msg)
}

// sendDiffLocked enqueues a diff for one subscriber. Caller holds mu.
func (h *Hub) sendDiffLocked(clientID, subID string, version uint64, serverTime string, upserts []json.RawMessage, deletes []int64) {
	c := h.clients[clientID]
	if c == nil {
		return
	}
	msg, err := json.Marshal(diffPayload{
		Type:       "diff",
		SubID:      subID,
		Version:    version,
		ServerTime: serverTime,
		Upserts:    upserts,
		Deletes:    deletes,
	})
	if err != nil {
		return
	}
	if h.trySendLocked(c, msg) {
		h.Metrics.DiffsSent.Add(1)
	}
}

// trySendLocked pushes msg onto the client's bounded queue without blocking.
// If the queue is full, the client is marked overrun; its writer will emit
// resync_required and messages are dropped until the client resubscribes.
// Caller holds mu (at least RLock is sufficient, but callers use Lock).
func (h *Hub) trySendLocked(c *Client, msg []byte) bool {
	if c.Overrun.Load() {
		return false
	}
	select {
	case c.Send <- msg:
		h.Metrics.BytesSent.Add(int64(len(msg)))
		return true
	default:
		c.Overrun.Store(true)
		return false
	}
}
