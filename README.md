# learn-cdc — a hands-on CDC tenant-migration lab

A laptop-sized reproduction of the multi-store tenant-migration problem. Two
isolated "environments", a gateway that owns routing and the cutover flip, a
CDC pipeline between them, a realistic dual-store write load, and a Go
orchestrator that performs **quiesce → marker → drain → flip** with a 60 s budget.

Designed so you can **reproduce each failure mode and then fix it**, which is
where the learning is. Pure docs-and-diagrams understanding doesn't survive
contact with reality; seeing the torn write and the fix in your own terminal
does.

> This README is the operating manual + concept guide. `docs/build-brief.md` is
> kept around only as the original design artifact used to bootstrap the lab —
> you don't need to read it.


## 1. The problem this lab teaches

You have a tenant whose data is split across **two stores that don't share a
transaction**: a Postgres row and a Mongo document for the same logical
"order", linked by a shared `order_uid`. The tenant needs to move from one
environment ("source", say a shared cluster) to another ("target", say a
dedicated cluster) **with no downtime and no data loss**.

The two questions the lab asks you to feel in your fingertips:

1. **Why can't I just flip a switch?**
   Because the two CDC pipelines (PG and Mongo) have independent lag.
   At the moment you flip, one side may have replicated and the other not — so
   the target ends up with a Postgres row whose Mongo events are missing.
   That's a **torn cross-store write**.

2. **Why doesn't a UUID primary key save me?**
   It saves the *primary key* from colliding, but every other env-scoped
   counter — human-facing order numbers, child-table serials, the Mongo
   "counters collection" pattern — still resets at 1 on the new env and
   collides with migrated rows. The PK isn't the trap. **Env-scoped
   counters** are.

The orchestrator's job is to make the cutover correct *despite* both of those
hazards, and to **fail closed** (lift readonly, leave the tenant on source, no
data lost) if it can't.


## 2. Architecture

Four Docker networks drawn as vertical lanes. **Each box's horizontal extent
is exactly the set of networks it joins** — read membership by reading width.
The two source DBs live only in `source_net`, the targets only in `target_net`,
loadgen only in `api_net`. Kafka Connect straddles `source_net · target_net ·
infra_net`. The gateway and orchestrator straddle `api_net · source_net ·
target_net`. (Lane order chosen so each straddler's span is contiguous.)

```
  ┌───────────┐  ┌─────────────────┐  ┌─────────────────┐  ┌───────────┐
  │  api_net  │  │   source_net    │  │   target_net    │  │ infra_net │
  │           │  │                 │  │                 │  │           │
  │ ┌───────┐ │  │ ┌─────────────┐ │  │ ┌─────────────┐ │  │ ┌───────┐ │
  │ │loadgen│ │  │ │ source-pg   │ │  │ │ target-pg   │ │  │ │ kafka │ │
  │ └───────┘ │  │ └─────────────┘ │  │ └─────────────┘ │  │ └───────┘ │
  │           │  │ ┌─────────────┐ │  │ ┌─────────────┐ │  │           │
  │           │  │ │ source-mongo│ │  │ │ target-mongo│ │  │           │
  │           │  │ └─────────────┘ │  │ └─────────────┘ │  │           │
  │           │  │ ┌─────────────────────────────────────────────────┐ │
  │           │  │ │            Kafka Connect (Debezium)             │ │
  │           │  │ └─────────────────────────────────────────────────┘ │
  │ ┌─────────────────────────────────────────────────┐ │  │           │
  │ │                  gateway :8080                  │ │  │           │
  │ └─────────────────────────────────────────────────┘ │  │           │
  │ ┌─────────────────────────────────────────────────┐ │  │           │
  │ │                 orchestrator CLI                │ │  │           │
  │ └─────────────────────────────────────────────────┘ │  │           │
  └───────────┘  └─────────────────┘  └─────────────────┘  └───────────┘
```

### Flow of data and control

The first diagram answers *"what's on which network."* This one answers
*"who talks to whom, in which direction."* Solid arrows = the active env at
steady state; dotted arrows = the inactive env (becomes active after cutover).

```mermaid
flowchart LR
    loadgen([loadgen<br/>3 QPS]):::tool
    orch([orchestrator CLI]):::tool
    gw["gateway :8080<br/>tenant→env map<br/>dual writes"]:::svc
    kafka{{"Kafka + Kafka Connect<br/>Debezium sources + sinks"}}:::svc

    spg[(source-pg)]:::db
    smg[(source-mongo)]:::db
    tpg[(target-pg)]:::db
    tmg[(target-mongo)]:::db

    loadgen -- "POST/PATCH/GET" --> gw
    orch -- "admin: readonly / env / inflight" --> gw

    gw -- "active: dual write" --> spg
    gw -- "active: dual write" --> smg
    gw -. "inactive (until cutover)" .-> tpg
    gw -. "inactive (until cutover)" .-> tmg

    spg -- "WAL (pgoutput)" --> kafka
    smg -- "change stream" --> kafka
    kafka -- "JDBC sink upsert" --> tpg
    kafka -- "Mongo sink (CDC handler)" --> tmg

    orch -- "write marker" --> spg
    orch -- "write marker" --> smg
    orch -- "poll marker" --> tpg
    orch -- "poll marker" --> tmg

    classDef svc fill:#cfe8ff,stroke:#1d6fa5,color:#0b3a5e
    classDef db fill:#ffe9c4,stroke:#a66a00,color:#5a3a00
    classDef tool fill:#e6e6e6,stroke:#666,color:#222
```

Mapping arrows back to networks:

| Arrow | Happens over |
|---|---|
| `loadgen → gateway`, `orchestrator → gateway` (admin) | `api_net` |
| `gateway → source-pg/mongo`, `orchestrator → source-pg/mongo` (marker) | `source_net` |
| `gateway → target-pg/mongo`, `orchestrator → target-pg/mongo` (poll), `kafka-connect → target-pg/mongo` (sink) | `target_net` |
| `source-pg/mongo → kafka-connect` (CDC capture) | `source_net` |
| `kafka-connect ↔ kafka` | `infra_net` |

### Why each piece is here

| Piece | Why |
|---|---|
| **`source_net` / `target_net`** | The two isolated tenant-env planes. DBs in one env are not directly addressable from the other; only services that legitimately straddle both (gateway, Kafka Connect, orchestrator) join both. |
| **`api_net`** | Models a public ingress / LB in front of the gateway. Clients (loadgen, orchestrator's HTTP admin calls) live here and have **no direct access** to either env's DBs — the gateway is the only edge. |
| **`infra_net`** | Kafka's internal plane. Connect straddles `infra_net + source_net + target_net` because it needs Kafka *and* both env DBs to capture and apply. |
| **Gateway** | The single routing authority. Cutover = an atomic in-memory flip in this process's `tenant→env` map. No DNS, no reload. This is what makes "instant flip" possible. |
| **Dual writes from gateway** | Models the realistic case: every order creates a PG row *and* a Mongo doc with a shared `order_uid`. These two writes are sequential, not transactional. That non-atomicity is the bug surface. |
| **Debezium + Kafka Connect** | The CDC plane. Two sources (PG via logical replication, Mongo via change streams) → topics → two sinks (JDBC into PG, MongoDbHandler into Mongo). |
| **Loadgen** | Generates correlated POST/PATCH/GET traffic. The default 3 QPS keeps things human-visible; CDC catches up instantly at steady state, so we **inject lag deliberately** to expose the bugs. |
| **Orchestrator** | Implements the correct cutover procedure as a Go CLI: readonly → drain inflight → write marker → wait for marker on both targets → reconcile → advance sequences → flip env → lift readonly. All wrapped in a 60 s budget so failure is bounded. |

### The data model

The cross-store coupling: one create-order request from the gateway writes a
PG row **and** a Mongo doc that share the same `order_uid`. The two writes
are sequential — no distributed transaction — which is exactly what makes the
torn write in EXP-1 possible.

**`orders` (Postgres)**

| Column        | Type                    | Key | Note |
|---------------|-------------------------|-----|------|
| `id`          | UUID                    | PK  | app-generated |
| `tenant_id`   | TEXT                    |     | |
| `order_uid`   | UUID                    | UK  | **cross-store correlation key** (matches Mongo `order_uid`) |
| `order_no`    | BIGINT IDENTITY         | UK  | **env-scoped sequence — EXP-3 bug surface** |
| `customer_id` | UUID                    |     | |
| `status`      | TEXT                    |     | |
| `total_cents` | BIGINT                  |     | |
| `created_at`  | TIMESTAMP               |     | plain `TIMESTAMP` (not TZ) — JDBC sink can't round-trip `TIMESTAMPTZ` |

**`order_events` (Mongo)**

| Column       | Type     | Key | Note |
|--------------|----------|-----|------|
| `_id`        | string   | PK  | app-generated UUID string |
| `order_uid`  | string   |     | matches `orders.order_uid` |
| `tenant_id`  | string   |     | |
| `event_type` | string   |     | `order.created`, `order.status_changed`, … |
| `payload`    | document |     | event-specific fields |
| `ts`         | date     |     | |

`order_no` exists specifically so you can hit the **env-scoped sequence bug**
in EXP-3. UUID PKs *don't* protect you here.


## 3. Quick start

```bash
make up         # build + start DBs, Kafka, Connect, gateway, pre-build orchestrator image
make bootstrap  # rs.initiate on both Mongo nodes, wait for Connect REST
make register   # POST 4 connectors, wait until each is RUNNING
```

Verify:

```bash
docker compose ps
curl -s localhost:8083/connectors | jq    # ["pg-source","mongo-source","pg-sink","mongo-sink"]
curl -s localhost:8080/healthz            # "ok"
```

Run the experiments — order doesn't matter, each does a full reset first:

```bash
make exp-0   # happy-path CDC
make exp-1   # reproduce the torn write
make exp-2   # correct cutover; reconcile = PASS
make exp-3   # env-scoped sequence collision, then fixed
make exp-4   # fail-closed abort under budget
```

GUI inspection (optional):

```bash
make pgadmin            # http://localhost:5050  admin@local.com / admin
# For Mongo: install MongoDB Compass on the host and connect to:
#   mongodb://localhost:27017/?directConnection=true   (source)
#   mongodb://localhost:27018/?directConnection=true   (target)
# directConnection=true is required from the host (the RS advertises the
# in-network hostnames source-mongo / target-mongo which don't resolve).
make load               # ~3 QPS so the UIs show movement
```

Cleanup:

```bash
make down    # stop containers (keep volumes)
make clean   # also nuke volumes; next `make up` is a virgin install
```


## 4. The cutover procedure — why each step exists

The orchestrator implements steps 1–8 below. Steps 2–7 are wrapped in
`context.WithTimeout(60s)`; the readonly lift in step 8 runs in a `defer` and
is **outside** the budget, so it always fires (even on abort).

```mermaid
sequenceDiagram
    autonumber
    participant O as orchestrator
    participant G as gateway
    participant SP as source PG
    participant SM as source Mongo
    participant K as Kafka + Connect
    participant TP as target PG
    participant TM as target Mongo

    Note over O,G: budget starts (default 60s)
    O->>G: POST /admin/.../readonly {value:true}
    G-->>O: ok — new writes blocked

    loop until inflight == 0
        O->>G: GET /admin/.../inflight
        G-->>O: { count: n }
    end
    Note over O: all in-flight writes drained

    O->>SP: INSERT _migration_marker(id=UUID)
    O->>SM: insertOne {_id: UUID}
    Note over O: marker emitted on BOTH source stores

    par CDC propagates
        SP->>K: WAL stream
        K->>TP: sink upsert
    and
        SM->>K: change stream
        K->>TM: sink CDC handler
    end

    par poll marker visibility
        O->>TP: SELECT count(*) WHERE id=UUID
        TP-->>O: 1
    and
        O->>TM: countDocuments({_id: UUID})
        TM-->>O: 1
    end
    Note over O: CDC has caught up<br/>past every write before readonly

    O->>TP: reconcile counts
    O->>TM: reconcile counts
    O->>TP: setval(order_no, max+1000) — env-scoped seq advance

    O->>G: POST /admin/.../env {env:"target"}
    G-->>O: atomic in-memory flip — target is now active

    Note over O,G: deferred (outside budget):
    O->>G: POST /admin/.../readonly {value:false}
    G-->>O: tenant live on target
```

| # | Step | Why |
|---|------|-----|
| 1 | `POST /admin/.../readonly {value:true}` | Stops *new* writes immediately. The clock starts now. Existing in-flight handlers are NOT cancelled — they get to finish. |
| 2 | Poll `GET /admin/.../inflight` until 0 | We must let every write that already passed the readonly check complete. Without this, the marker in step 3 could be ordered *before* a PG row whose Mongo doc has yet to be written, and we'd cut over while a torn write is still in motion. |
| 3 | Insert a marker row on SOURCE PG *and* a marker doc on SOURCE Mongo (same UUID) | The marker is the **synchronization point**. Postgres logical replication and Mongo change streams are FIFO per stream — anything committed *before* the marker will reach the target *before* the marker does. |
| 4 | Wait until the marker appears on **both** target stores | This is the proof that CDC has drained past every write committed before readonly began. Two errgroup goroutines poll the target PG and target Mongo independently. |
| 5 | Reconcile counts (orders, events) | Sanity check. If counts don't match, the marker shouldn't have arrived; aborting here protects against silent connector bugs. |
| 6 | `SELECT setval(pg_get_serial_sequence('orders','order_no'), max(order_no)+1000)` on target | **EXP-3 fix.** Replicated rows on target carry their original `order_no` values, but the target's sequence still says "next value = 1". Without this bump, the very first POST on target collides with a migrated row. |

> **Why `+1000` and not `+1`?** It's a chosen safety margin, not a derived
> minimum. `+1` would technically suffice if you fully trust the marker drain
> in step 4. `+1000` buys (a) a cushion against any subtle race we hadn't
> reasoned about — a post-readonly write that snuck in, a connector restart
> at the wrong moment, etc., and (b) easy debugging: a row born on target
> after cutover always has `order_no ≥ source_max + 1000`, so you can tell
> pre- vs post-migration rows apart at a glance. Real migrations often use
> `+1000`, `+10 000`, or larger for the same reasons. Sequences are cheap;
> gaps don't matter for correctness.
| 7 | `POST /admin/.../env {env:target}` | Atomic in-memory flip in gateway. All new requests immediately go to target. |
| 8 | `POST /admin/.../readonly {value:false}` (defer) | Tenant is live again. If anything in steps 2–7 failed, we still arrive here — the tenant goes back to writing on **source** (env was never flipped) with no readonly stuck on, no data lost. |

### Why "fail closed"?

If we instead lifted readonly *and* flipped env on partial failure, we could
end up with writes split across both envs, both pipelines lagging, and no
single source of truth. By bounding the procedure and reverting on any error,
we preserve a critical invariant: **at any instant, exactly one env is
authoritative for this tenant**.


## 5. The experiments

Each experiment is idempotent — calls `setup` first, which waits for the
gateway and Connect to be ready and runs a full reset (drops connectors,
consumer groups, CDC topics, the PG replication slot, all rows on both sides,
re-registers connectors). So order doesn't matter and reruns are safe.

### EXP-0 — happy-path CDC

POST one order, then poll until it shows up in target PG and target Mongo.
Proves the pipeline is wired correctly. If exp-0 fails, nothing else will work.

### EXP-1 — reproduce the torn write

```
[load running] → pause mongo-sink → drive 20s of writes → naive flip env=target → query target
```

- Pause `mongo-sink` so PG CDC keeps flowing but Mongo CDC is stuck.
- Drive 20 s of dual writes; source has both halves of every order, but target
  only got the PG halves.
- Do a **naive flip** straight via `POST /admin/.../env` — no orchestrator, no drain.
- Query target: at least one order row exists whose `order_events` doc is
  missing. That's the torn write.

**Why this bug?** Mongo-sink lag and PG-sink lag are independent. The gateway
has no idea that one pipeline is behind. Flipping the routing map without
proving both pipelines have drained = visible inconsistency.

**What to remember:** there's nothing wrong with the *individual* writes. The
bug is in the *moment of flip*. Hence the marker.

### EXP-2 — correct cutover

Same starting conditions as a steady-state pipeline. Drive 15 s of load,
wait for CDC to catch up (the script polls counts until equal — *that polling
is also what the orchestrator's marker step proves, more precisely*), then run
the orchestrator. Reconcile (counts + checksums over `order_uid`) must equal.

**Why this works where EXP-1 didn't:** the marker forces us to wait until
*both* pipelines have a known synchronization point past every write committed
before readonly. There's no way to be torn at flip time because every write
that existed at flip time has provably already replicated.

### EXP-3 — env-scoped sequence collision

The lab's most counter-intuitive lesson.

1. Drive load on source so `order_no` reaches, say, 50.
2. Cutover to target *without* the sequence-advance step (`--skip-advance`).
3. POST a new order to the (now-active) target via the gateway.
4. Observe: HTTP 500 with `duplicate key value violates unique constraint orders_order_no_key`. The new row's `order_no` came from the target's sequence, which still says "next = 1", but `order_no=1` is already there (replicated from source).
5. Manually bump the target sequence; retry the POST → 201.

**Why a UUID PK doesn't help:** the UUID PK is fine. The collision is on the
*separate unique index* over `order_no`. UUIDv7 / UUIDv4 don't matter; the bug
isn't about the PK. The bug is **any per-environment counter that survives a
cutover unchanged**.

**What to remember:** every env-scoped sequence (PG IDENTITY / SERIAL, Mongo
counter-collection, child-table serials) needs an explicit advance step at
cutover. The orchestrator does this for `order_no`. A real system needs the
same for every such counter, and a way to enumerate them.

### EXP-4 — fail-closed abort

Pause `mongo-sink` so the marker never reaches target Mongo. Run the
orchestrator with a 20 s budget. Expectations:

- Exit non-zero within ~20 s.
- `env` still `source`, `readonly` lifted.
- Source row count unchanged from before the attempt (no data lost).

**Why this matters:** in production you will hit transient failures. The
question is what your migration does when they happen. "Stuck readonly +
half-flipped" is the worst outcome. The orchestrator's bounded budget plus
`defer`-based readonly lift guarantees we end up in a clean, recoverable
state.


## 6. Inspecting state — what to look at, and why

**Live replication-slot lag (run this in another terminal while a sink is paused):**

```bash
watch -n1 'docker exec source-postgres psql -U postgres -tAc \
  "SELECT slot_name, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots;"'
```

You'll see the slot grow when a downstream stops consuming. This is what slot
bloat looks like in production — a paused/crashed sink leaves WAL piling up on
the source until disk is full.

**Connector health:**

```bash
curl -s localhost:8083/connectors/pg-sink/status    | jq
curl -s localhost:8083/connectors/mongo-sink/status | jq
```

When a sink task fails, its `tasks[].trace` contains the underlying SQL error
or Java exception. That's almost always where to start when reconcile fails.

**Direct DB peeks:**

```bash
# Postgres
docker exec -it source-postgres psql -U postgres -d tenant_db
docker exec -it target-postgres psql -U postgres -d tenant_db
# Mongo
docker exec -it source-mongo mongosh tenant_db
docker exec -it target-mongo mongosh tenant_db
```

**Reconcile (counts + md5 checksums over `order_uid`):**

```bash
make reconcile
```

**Side-by-side per-order check across all four stores:**

```bash
UID="..."
docker exec source-postgres psql -U postgres -d tenant_db -c "SELECT * FROM orders WHERE order_uid='$UID';"
docker exec target-postgres psql -U postgres -d tenant_db -c "SELECT * FROM orders WHERE order_uid='$UID';"
docker exec source-mongo mongosh --quiet tenant_db --eval "db.order_events.find({order_uid:'$UID'}).toArray()"
docker exec target-mongo mongosh --quiet tenant_db --eval "db.order_events.find({order_uid:'$UID'}).toArray()"
```

**GUIs:** `make pgadmin` (web, pre-registers both PGs at
http://localhost:5050). For Mongo, install [MongoDB Compass](https://www.mongodb.com/products/tools/compass)
on the host and connect with `mongodb://localhost:27017/?directConnection=true`
(source) or `mongodb://localhost:27018/?directConnection=true` (target).


## 7. Things that are not obvious (why each one is here)

These are the things that took meaningful debugging. Save them for next time.

- **`wal_level=logical`, `max_replication_slots=5`, `max_wal_senders=5`** on
  Postgres. Debezium uses logical decoding via the `pgoutput` plugin. Without
  these the connector silently can't subscribe.
- **`REPLICA IDENTITY FULL` on every captured table.** Debezium needs to
  emit the previous values for UPDATE/DELETE; without FULL it can only see
  the PK columns and the JDBC sink's upsert SMT chain breaks. *(SMT = Single
  Message Transform — Kafka Connect's per-record inline transformation hook.
  `ExtractNewRecordState` (in `pg-source`, unwraps the Debezium envelope)
  and `RegexRouter` (in `pg-sink`, rewrites topic names to table names) are
  both SMTs.)*
- **`rs.initiate()` on Mongo** — even for a single node. Change streams
  require a replica set. The single-node RS is enough for the lab and is
  configured with `--replSet rs0`.
- **`directConnection=true` on host-side Mongo URIs.** Inside Docker, the
  RS advertises `source-mongo:27017` (its in-network hostname). From the host
  that name doesn't resolve, so the driver fails RS discovery. `directConnection=true`
  tells it to skip discovery and talk to the literal endpoint. Mutually
  exclusive with `replicaSet=`.
- **`db.getCollection('_migration_marker')` in mongosh.** Property accessors
  on `db.` don't work for names with a leading underscore (`db._foo` returns
  `undefined`). Use `getCollection()`.
- **Marker PK column is named `id` (not `marker_id`).** This lets the JDBC
  sink reuse `pk.fields=id` across all three tables (`customers`, `orders`,
  `_migration_marker`) instead of per-table overrides.
- **`TIMESTAMP`, not `TIMESTAMPTZ`.** With `time.precision.mode=connect`,
  Debezium emits `TIMESTAMPTZ` columns as `ZonedTimestamp` (string semantic
  type). The JDBC sink can't auto-cast string → `timestamptz`. `TIMESTAMP`
  round-trips through Kafka Connect's logical `Timestamp` type cleanly.
- **`snapshot.mode=never` on pg-source.** Debezium 2.5's enum doesn't include
  `no_data`; `never` is the closest semantic. We don't want an initial table
  scan — only streaming new changes.
- **No `ExtractNewDocumentState` SMT on mongo-source.** The MongoDB sink's
  `MongoDbHandler` *needs* the full Debezium envelope (the `op` field) to
  decide insert/update/delete. Stripping the envelope on the source side
  breaks it.
- **`delete.on.null.values` removed from mongo-sink.** With the CDC handler,
  deletes are driven by the envelope's `op=d`, not by null-value tombstones.
  Setting both leads to a configuration validation error.
- **`os.Exit(rc)` skips defers.** The orchestrator wraps its body in
  `realMain() int` and the top-level `main()` does `os.Exit(realMain())`, so
  the deferred readonly-lift always runs. Calling `os.Exit(1)` directly on
  abort *silently* leaves readonly stuck on — and we discovered this in EXP-4
  the hard way.
- **Connect topic data outlives a connector.** Deleting a connector via
  `DELETE /connectors/X` does *not* delete its topics or its consumer-group
  offsets. After re-registering, old records get replayed and tripped
  secondary unique indexes (the `order_no` UNIQUE on PG). `scripts/reset.sh`
  explicitly nukes topics + consumer groups for a true fresh start.


## 8. File layout

```
docker-compose.yml          # all services + networks + healthchecks
Makefile                    # high-level ops: up, bootstrap, register, exp-*, …
.env                        # ports, creds, tenant, db names (single source of truth)
sql/                        # source + target Postgres DDL
mongo/                      # rs.initiate + collection init scripts
connect/                    # custom Kafka Connect image + 4 .json.tpl + register.sh
gateway/                    # Go HTTP service: dual writes, admin endpoints
orchestrator/               # Go CLI: cutover with budget + fail-closed
loadgen/                    # Go: ~3 QPS POST/PATCH/GET to gateway
scripts/                    # _common.sh, reset.sh, reconcile.sh, exp-0…exp-4.sh
docs/build-brief.md         # original design brief; build-time artifact only
```

The connector configs live as `.tpl` (envsubst templates); `register.sh`
expands them with `.env` values at registration time. Everything tenant- or
db-name-specific flows from `.env` → `_common.sh` → scripts/templates.


## 9. Extending the lab

A few directions if you want to take it further:

- **Reverse-direction migration.** `make cutover-reverse` runs the
  orchestrator with `--reverse` (`--to source`). Try EXP-2 in both directions
  and confirm the procedure is symmetric.
- **More env-scoped counters.** Add a child table with a SERIAL, or a Mongo
  counters collection. The cutover should advance *all* of them or EXP-3-style
  bugs come back. Use this to teach how brittle "we only have one sequence"
  assumptions are.
- **Multiple tenants.** The gateway's map is `tenant→state`, so the
  abstraction is there. Add a second tenant and verify that cutting over
  tenant A doesn't affect tenant B mid-flight.
- **A real consumer-lag assertion.** The orchestrator's drain currently
  waits only on marker visibility. A stronger version polls Kafka consumer-group
  lag and asserts it's zero. Useful for high-throughput tenants where the
  marker race is tighter.
- **Make the marker idempotent on retry.** Right now the orchestrator emits a
  fresh marker UUID on each invocation; if you wanted resumable cutovers,
  you'd persist the marker id in some state store and re-poll on retry.


## 10. The two muscle-memory moments

If you internalize nothing else from this lab, internalize these two:

1. **In EXP-1 you see a target order row with no Mongo doc.** Not because the
   gateway is buggy, not because Debezium is buggy — because two independent
   pipelines have independent lag, and you flipped the routing without
   proving they had drained.

2. **In EXP-2, the same procedure with quiesce + marker + drain makes that
   impossible.** Not "less likely" — *impossible at flip time*. The marker is
   a proof, not a heuristic.

That's the whole lab.
