# mini-livegraph

Real-time query push over PostgreSQL logical replication: tail WAL, coalesce topic invalidations, re-query + diff, and fan out over WebSockets.

![mini-livegraph live demo](assets/demo.gif)

*20s demo: live 50-write burst → `kill -9` the server → 50 rows written while it is down → restart → both feeds catch up instantly from the checkpointed WAL position.*

---

## Architecture

```
Writers / psql / bench
           │  INSERT / UPDATE / DELETE
           ▼
   ┌───────────────┐
   │  PostgreSQL   │  wal_level=logical, REPLICA IDENTITY FULL
   │   (Docker)    │  writes row-level changes to WAL
   └───────┬───────┘
           │  pgoutput logical replication stream (proto_version '1')
           ▼
   ┌─────────────────────────┐
   │       WAL Tailer        │  buffers tx ops until COMMIT
   │  + LSN Checkpointer     │  atomic checkpoint.lsn + slot confirmed_flush_lsn
   └───────────┬─────────────┘
               │  invalidated topics, e.g. "comments:file_id=42", "files:id=42"
               ▼
   ┌─────────────────────────┐
   │  Inverted Topic Index   │  O(1) topic -> Set<QueryKey> (+ files:* wildcard)
   │  + Query Registry       │  500 clients multiplex onto 1 QueryState
   └───────────┬─────────────┘
               │  marks QueryKeys dirty -> 15ms coalescing window
               ▼
   ┌─────────────────────────┐
   │  Re-query Worker Pool   │  8 workers; 1 SQL SELECT per dirty QueryKey
   │  + Row Diff Engine      │  computes {upserts, deletes} vs lastResult
   └───────────┬─────────────┘
               │  non-blocking fan-out (64-slot bounded channel per client)
               ▼
      WS Clients (1..N)        slow client overflows -> resync_required
```

| Query | Params | Watched topic(s) |
|---|---|---|
| `comments_by_file` | `file_id` | `comments:file_id=<id>` |
| `file_detail` | `file_id` | `files:id=<id>` |
| `all_files` | — | `files:*` |

---

## Benchmarks

Environment: PostgreSQL 16 (Docker), Go 1.26.5, single Apple Silicon Mac, loopback networking. Reproduce with `make bench` (or `go run ./cmd/bench -mode all -server-bin ./bin/mini-livegraph-server`).

| Experiment | Measured result | Comparison / detail |
|---|---|---|
| Multiplexing | **500 clients → 10 queries per refresh** | 50 clients/file share one `QueryState` |
| Steady DB load | **1,000 queries vs 19,983 baseline** (20× fewer) | 10s @ 100 writes/s; baseline = 500 clients × 4 polls/sec = 2,000 QPS |
| Burst coalescing | **200 rapid writes → 67 queries** | back-to-back writes collapsed by 15ms coalescing window |
| Total DB queries | **1,067 vs 20,159 baseline** (18.9× fewer) | 1,200 writes over 10.08s; 105.9 QPS actual vs 2,000 QPS naive polling |
| Payload reduction | **96.61% less bytes** | 15,150,500 diff bytes vs 447,484,000 full-snapshot bytes; avg diff frame 284 B |
| End-to-end latency | **p50 10.52 ms · p95 16.68 ms · p99 17.21 ms** | 60,000 samples = 1,200 writes × 50 subscribers; `ts=<unixnano>` embedded in `body`, receive time minus write time |
| Slow consumers | **0 resyncs** | 500 clients under load; 64-slot bounded queue per client never overflowed |
| Crash recovery | **53/53 rows, 0 missed** | 10 subscribers → `SIGKILL` → 50 inserts while down → restart → WAL replay → reconnect → row-for-row Postgres compare |

```bash
# full benchmark + crash recovery
make bench

# or load-only against an already running server
make load
```

---

## Design Tradeoffs

- **Invalidation + re-query vs. in-memory incremental view maintenance.** We recompute the affected SQL query and diff the result instead of trying to update query results row-by-row in memory. This avoids re-implementing Postgres query semantics (joins, filters, aggregates, collations, `NULL`s, transactions) in the hub, and matches the pragmatic tradeoff used by systems like LiveGraph: correctness stays in Postgres, while coalescing and multiplexing keep re-query cost low.
- **`REPLICA IDENTITY FULL` vs. a PK→`file_id` lookup map.** FULL writes the whole old row into WAL, so `DELETE` and file-moving `UPDATE`s directly tell us which `comments:file_id=<id>` topic to invalidate. The alternative is default identity (PK only) plus an in-memory `comment_id → file_id` reverse map, which must be kept perfectly consistent with Postgres across restarts and misses. We pay extra WAL volume for much simpler, stateless invalidation.
- **At-least-once delivery + idempotent versioned resync.** The tailer checkpoint advances only after a commit's topics are handed to the hub and queued to clients; LSN confirmation to Postgres happens after that. A crash between emit and persist replays a transaction instead of losing it (at-least-once). Clients apply versioned upserts/deletes idempotently, and slow-consumer overflow sends `resync_required` for a fresh snapshot, so duplicates and dropped intermediate diffs are self-healing without exactly-once machinery.
- **Single-node bottleneck, and horizontal scale path.** One tailer + hub process owns the slot, query registry, and fan-out; all SQL reloads and WS writes share that node. To scale, shard by table/tenant: run multiple invalidator/tailer processes (each owning a replication slot or publication partition) that publish invalidations into Kafka or Redis pub-sub; horizontally scaled stateless-ish hub nodes consume invalidations, own their subset of `QueryState`s (consistent hashing by `QueryKey`), and serve their WebSocket clients. Each shard keeps its own bounded queues/resync path, and WAL retention per slot is monitored.

---

## Quickstart

```bash
docker compose up -d && make run
# open http://localhost:8080
```

`make run` waits for Postgres to be healthy, applies `schema.sql` (idempotent), and starts the server. The compose file maps host port **5433** → container 5432, so it won't collide with a local Postgres on 5432; the server/bench default DSN uses 5433.

Drive it from `psql` and watch the server terminal print committed topic invalidations:

```sql
INSERT INTO comments (file_id, author, body) VALUES (1, 'you', 'hello');
UPDATE comments SET file_id = 2 WHERE id = 1;   -- invalidates old + new file topics
DELETE FROM comments WHERE id = 1;              -- old file_id comes from REPLICA IDENTITY FULL
BEGIN; INSERT INTO comments (file_id, author, body) VALUES (1,'ghost','rollback'); ROLLBACK; -- emits nothing
```

Open `http://localhost:8080` for two live feeds on `comments_by_file(1)`, INSERT/UPDATE/DELETE/50-write burst buttons, diff counter, and write→receive latency.

---

## Metrics & Crash Recovery

`GET /metrics` returns atomic JSON counters (no Prometheus dependency):

```json
{"db_queries":1067,"wal_events":1200,"diffs_sent":53300,"bytes_sent":15150500,"resyncs":0}
```

Scripted crash-recovery demo (stop any running server first so it releases the slot):

```bash
make recovery
```

It starts a managed server, attaches 10 subscribers, `SIGKILL`s the server, inserts 50 rows while it is down, restarts from `checkpoint.lsn`, waits for the tailer to replay all 50 committed transactions, reconnects clients, and asserts every snapshot matches Postgres row-for-row.

Why recovery works: the replication slot (`livegraph_slot`) retains unconfirmed WAL, and `checkpoint.lsn` stores `lastFlushedLSN` via temp-file + atomic rename on every commit. The restarted server passes that LSN to `START_REPLICATION` and confirms new LSNs to Postgres only after events are emitted and checkpointed.

---

## Project Layout

```
mini-livegraph/
├── docker-compose.yml       # Postgres 16 with wal_level=logical
├── schema.sql               # files, comments, REPLICA IDENTITY FULL, publication, seed
├── Makefile                 # make run / bench / load / recovery
├── cmd/server/main.go       # server bootstrap, SQL loader, WS protocol, demo API, /metrics
├── cmd/bench/main.go        # 500-client load, latency, coalescing, crash-recovery CLI
├── internal/wal/tailer.go   # replication connection, pgoutput, tx buffering, LSN checkpoint
├── internal/hub/hub.go      # topic index, query registry, coalescer, workers, diff, fan-out
├── internal/hub/metrics.go  # atomic counters for /metrics
├── web/index.html           # 1-file live demo UI
└── assets/demo.gif          # 20s live demo recording
```
