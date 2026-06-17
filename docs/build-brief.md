# Hands-On CDC Migration Lab — Build Brief

> **This is the design brief used to bootstrap the lab, kept as a build-time artifact.**
> For the user-facing operating manual and concept guide, read `README.md` instead.
> Useful here: Part 4's "Build prompt" is a decent starting template if you want
> to re-create a similar lab on a different stack.
>
> **Naming drift during implementation:** the brief talks about `public_net` /
> `private_net`. The implementation renamed those to `source_net` /
> `target_net` (more honest about what they model) and added an `api_net`
> for the client→gateway plane. See `README.md` §2 for the current topology.

A laptop-sized reproduction of the tenant-migration problem: two isolated "environments," a gateway that owns routing and the cutover flip, a CDC pipeline between them, a realistic dual-store write load, and a Go orchestrator that performs the quiesce → marker → drain → flip cutover. Designed so you can **reproduce each failure mode and then fix it**, which is where the learning is.

---

## Part 1 — What to keep / change in your idea

| Your idea | Verdict |
|---|---|
| docker-compose + multiple networks for two environments | Keep. `public_net` (source env) and `private_net` (target env), plus a shared `infra_net` for Kafka/Connect. |
| Gateway proxies both networks and flips the switch | Keep — this *is* the control-plane. The gateway is the only routing authority; cutover = flipping its in-memory `tenant→env` map. No DNS. |
| Artillery sending ~3 QPS of randomized writes | Keep the rate for steady state, but **the load must hit the gateway, and the gateway does the dual write** (PG row + Mongo doc sharing `order_uid`). A small Go loadgen is a better fit than Artillery here (correlated writes + Go practice), but Artillery works if you prefer. |
| (missing) a way to see the failure modes | **Add a lag-injection knob.** At 3 QPS everything is caught up instantly. Pause the Mongo sink via Connect REST to force lag skew so the torn-write window becomes observable. Without this, the lab can't teach the thing it exists for. |

Gotchas to bake in from the start: Mongo change streams require a replica set (`rs.initiate()` even for one node); Postgres needs `wal_level=logical` and a role with `REPLICATION`; the Connect image needs **four** plugins (Debezium Postgres, Debezium Mongo, JDBC sink, Mongo sink) plus the Postgres JDBC driver.

---

## Part 2 — Architecture

```
            ┌─────────────┐
  loadgen ──►   gateway    │  owns tenant→env map; does dual writes;
  (3 QPS)   │  (Go, :8080) │  exposes admin: readonly / inflight / flip
            └──┬───────┬───┘
   public_net  │       │  private_net
    ┌──────────▼─┐   ┌─▼──────────┐
    │ source-pg  │   │ target-pg  │
    │ source-mongo   │ target-mongo
    └─────┬──────┘   └─────▲──────┘
          │ CDC capture     │ CDC apply
          │   ┌─────────────┴───────┐
          └──►│ Kafka + Kafka Connect│  (infra_net; reaches both envs)
              │ Debezium src + sinks │
              └──────────────────────┘
                        ▲
            ┌───────────┴───────────┐
            │ orchestrator (Go CLI) │  quiesce → marker → drain → flip
            └───────────────────────┘
```

**Data model (the cross-store coupling).** Each "create order" is one gateway request that writes a Postgres `orders` row and a Mongo `order_events` doc sharing a globally-stable `order_uid` — best-effort sequential, no distributed transaction. This is what makes torn writes possible and what the marker mechanism protects against.

**Migration direction.** Tenant starts pinned to `source` (public_net). CDC replicates source → target continuously. Cutover flips the gateway map to `target`; afterward writes go to target-pg/target-mongo and the source goes read-only (kept warm). Reverse is the same flow with directions swapped.

---

## Part 3 — Experiments (run in order; each builds intuition)

- **EXP-0 — Happy-path CDC.** Bootstrap, register connectors, start load. Write an order via the gateway; confirm it materializes in *both* target stores. Goal: see the pipeline work end to end.
- **EXP-1 — Reproduce the torn write (the bug).** Pause the Mongo sink (`PUT /connectors/mongo-sink/pause`). Keep writing for ~20s (PG replicates, Mongo doesn't). Do a **naive flip** (gateway map → target with no drain). Query the target: you'll find `orders` rows whose `order_events` doc is missing. That's the torn cross-store state you were warned about — now you've seen it.
- **EXP-2 — Correct cutover.** Resume the sink. Run the orchestrator: set read-only → wait in-flight == 0 → write markers to *source* → wait both markers visible on *targets* (+ optional consumer-lag==0) → advance sequences → flip map → lift read-only. Then run reconcile: counts and checksums must match. Goal: prove the quiesce+marker+drain procedure eliminates the EXP-1 bug.
- **EXP-3 — The env-scoped sequence bug.** The lesson is *not* "use UUID PKs" — those (esp. UUIDv7) do remove the primary-key instance, and you should use them. The bug is **any environment-scoped, locally-generated counter**, which survives UUID PKs: human-facing order/invoice numbers, child-table serials, the Mongo "counters collection" pattern. The schema here has a UUID-ish business key (`order_uid`) *and* a human-facing `order_no` drawn from a Postgres sequence. *Before* adding `advanceSequences`, after cutover POST a new order to the target: `order_no` restarts near 1 and collides with migrated rows (`duplicate key`/identity conflict) even though every UUID is fine. Add the sequence-advance step (on `order_no`); rerun; it succeeds. Goal: feel that the danger is local sequences, not PKs.
- **EXP-4 — Abort path / budget.** Keep the Mongo sink paused so the marker never lands. The orchestrator's 60s `context` deadline fires; it aborts, lifts read-only, leaves the tenant on `source`, loses nothing. Goal: see fail-closed in action.
- **EXP-5 (optional) — Reverse.** Migrate target → source using the same orchestrator with directions swapped.

A passing lab: EXP-2 reconcile is green, EXP-1 visibly produces torn rows, EXP-4 aborts within ~60s with zero data loss.

---

## Part 4 — Build prompt (paste into your coding agent)

> The prompt below is self-contained. Hand it to Claude Code (or similar) in an empty directory. It instructs the agent to build incrementally and verify each layer before moving on, which avoids the usual "everything at once, nothing works" failure.

```text
You are building a local, laptop-runnable lab that reproduces a multi-store CDC
tenant-migration. Build it INCREMENTALLY: bring up each layer, verify it with a
concrete check, and only then proceed. Do not write all services at once.

GOAL
Two simulated environments (source = "public", target = "private"), a gateway that
owns tenant routing and the cutover flip, a CDC pipeline (Debezium + Kafka Connect)
replicating source→target for both Postgres and MongoDB, a load generator, and a Go
orchestrator that performs a quiesce→marker→drain→flip cutover with a 60s budget.

REPO LAYOUT
  docker-compose.yml          # all services + networks: public_net, private_net, infra_net
  Makefile                    # up, bootstrap, register, load, cutover, reconcile, chaos-lag, abort, down
  .env                        # ports, creds, TENANT_ID
  sql/source_schema.sql       # customers, orders, _migration_marker; PUBLICATION; wal_level note
  sql/target_schema.sql       # same DDL; FKs created but initially NOT VALID / deferrable; marker table
  mongo/init-source.js        # rs.initiate(); create order_events, _migration_marker; indexes
  mongo/init-target.js        # rs.initiate(); same collections + indexes
  connect/Dockerfile          # cp-kafka-connect + 4 plugins + pg jdbc driver
  connect/*.json              # pg-source, mongo-source, pg-sink, mongo-sink (per spec below)
  connect/register.sh         # POST each connector to :8083, wait for RUNNING
  gateway/                    # Go HTTP service (spec below)
  orchestrator/               # Go CLI (spec below)
  loadgen/                    # Go load generator (spec below)
  scripts/reconcile.sh        # counts + checksums source vs target
  scripts/exp-*.sh            # one script per experiment EXP-0..EXP-4
  README.md                   # how to run each experiment

PINNED IMAGES (adjust only if a tag is unavailable)
  postgres:16, mongo:7, confluentinc/cp-kafka:7.6.0 (KRaft, single broker),
  connect/Dockerfile FROM confluentinc/cp-kafka-connect:7.6.0 and confluent-hub install:
    debezium/debezium-connector-postgresql, debezium/debezium-connector-mongodb,
    confluentinc/kafka-connect-jdbc, mongodb/kafka-connect-mongodb
  Go services: golang:1.22 multi-stage build.

NETWORKS
  source-postgres, source-mongo  -> public_net
  target-postgres, target-mongo  -> private_net
  kafka, kafka-connect           -> infra_net + public_net + private_net (must reach both DBs)
  gateway                        -> public_net + private_net (proxies to whichever env is active)
  loadgen, orchestrator          -> can reach gateway; orchestrator also reaches source+target DBs directly

DATABASES
  source-postgres: wal_level=logical, max_replication_slots/wal_senders >=5;
    a 'debezium' role WITH REPLICATION LOGIN; tables customers, orders, _migration_marker.
  orders(id UUID PK,                       -- app-generated UUID PK (sane default; dodges the PK collision)
         tenant_id UUID, order_uid UUID UNIQUE,    -- order_uid = cross-store correlation key
         order_no BIGINT GENERATED BY DEFAULT AS IDENTITY UNIQUE,  -- human-facing seq: the EXP-3 bug surface
         customer_id UUID, status TEXT, total_cents BIGINT, created_at TIMESTAMPTZ).
  _migration_marker(id UUID PK, emitted_at TIMESTAMPTZ).  -- PK named `id` to reuse sink pk.fields
  PUBLICATION dbz_pub FOR TABLE customers, orders, _migration_marker.
  source/target mongo: single-node replica set rs0 (rs.initiate). Collections order_events
    (doc: {_id, order_uid, tenant_id, event_type, payload, ts}) and _migration_marker ({_id, emitted_at}).

CONNECTORS (use topic.prefix tenant42.pg / tenant42.mongo; key = primary key)
  pg-source (Debezium Postgres): plugin pgoutput, slot dbz_slot, publication dbz_pub,
    table.include.list public.customers,public.orders,public._migration_marker,
    snapshot.mode no_data, signal.data.collection public.dbz_signal, heartbeat.interval.ms 10000,
    tombstones.on.delete true.
  mongo-source (Debezium Mongo): collection.include.list tenant_db.order_events,tenant_db._migration_marker,
    capture.mode change_streams_update_full, snapshot.mode initial,
    signal.data.collection tenant_db.dbz_signal, tombstones.on.delete true.
  pg-sink (JDBC sink to TARGET pg): topics tenant42.pg.public.customers,tenant42.pg.public.orders,
    tenant42.pg.public._migration_marker; insert.mode upsert; pk.mode record_key; pk.fields id;
    delete.enabled true; auto.create false; auto.evolve false.
  mongo-sink (Mongo sink to TARGET mongo): topics tenant42.mongo.tenant_db.order_events,
    tenant42.mongo.tenant_db._migration_marker; change.data.capture.handler MongoDbHandler;
    delete.on.null.values true; route each topic to its like-named collection.
  Trigger the initial incremental snapshot by inserting an 'execute-snapshot' signal into dbz_signal.

GATEWAY (Go, :8080) — the routing authority and app in one
  In-memory state: tenant -> {env: "source"|"target", readonly: bool}; an inflight write counter.
  App endpoints (operate on the ACTIVE env's PG + Mongo):
    POST /orders        -> if readonly: 503. Else inflight++, write PG orders row (app-generated
                           UUID id + order_uid; order_no left to the DB sequence) AND mongo
                           order_events doc with the shared order_uid (sequential, no txn),
                           inflight--, return order_uid. (This is the cross-store coupling.)
    PATCH /orders/{uid} -> update status in PG and append an event in mongo.
    GET  /orders/{uid}  -> read from active env (join PG row + mongo events).
  Admin endpoints:
    POST /admin/{tenant}/readonly {value:bool}
    GET  /admin/{tenant}/inflight        -> {count}
    POST /admin/{tenant}/env {env}        -> atomic flip
    GET  /admin/{tenant}                  -> full state
  Thread context.Context through handlers; clean shutdown on SIGTERM.

ORCHESTRATOR (Go CLI: `cutover --tenant <id> --to target`) — implements the §design logic
  1. POST readonly=true (clock starts). 2. Poll /inflight until 0 (timeout-guarded).
  3. Write a marker row to SOURCE pg _migration_marker(id=uuid) AND a doc to SOURCE mongo
     _migration_marker (orchestrator connects to source DBs directly = privileged path).
  4. errgroup: wait until that marker id is visible on BOTH target stores (poll every 200ms).
     Optionally also assert Kafka consumer-group lag == 0 for both sinks via Connect/Kafka.
  5. final reconcile (counts match). 6. advanceSequences on target — the PK is a UUID, so the
     collision risk lives on the human-facing sequence: setval(pg_get_serial_sequence('orders',
     'order_no'), max(order_no)+1000). 7. flip env to target.
     8. lift readonly. Wrap steps 2-7 in context.WithTimeout(60s); ANY error/timeout => abort:
     lift readonly, leave env=source, exit non-zero, print what failed. Fail closed.
  Provide a `--reverse` flag that swaps source/target roles.

LOADGEN (Go) — default 3 QPS to the gateway: ~70% POST /orders, ~25% PATCH, ~5% GET, randomized
  realistic fields. Flags: --qps, --burst (short high-rate burst to build a backlog).

CHAOS / LAG INJECTION (Makefile + scripts)
  chaos-lag:  curl -X PUT  connect:8083/connectors/mongo-sink/pause
  chaos-heal: curl -X PUT  connect:8083/connectors/mongo-sink/resume
  Used by EXP-1 and EXP-4 to create an observable skew between the two pipelines.

EXPERIMENT SCRIPTS (encode Part 3 of the plan)
  exp-0: bootstrap, register, load 30s, assert one order present in both target stores.
  exp-1: chaos-lag; load 20s; naive flip (POST /admin/.../env target, NO drain); query target;
         assert at least one orders row exists on target whose order_events doc is MISSING (torn).
  exp-2: chaos-heal; reset; run orchestrator cutover; run reconcile; assert counts+checksums equal.
  exp-3: run a version WITHOUT advanceSequences; POST /orders to target; the UUID id is fine but
         order_no restarts and collides -> assert duplicate order_no (unique/identity conflict);
         then run WITH advanceSequences (on order_no); assert success.
  exp-4: chaos-lag (leave paused); run orchestrator; assert it aborts within ~60s, env stays source,
         and reconcile of the source is unchanged (no data lost).

RECONCILE (scripts/reconcile.sh)
  Counts of orders/customers/order_events by tenant, source vs target.
  Checksums: PG md5(string_agg(order_uid::text, ',' ORDER BY order_uid)); Mongo equivalent over
  sorted order_uid. Print PASS/FAIL.

ACCEPTANCE CRITERIA
  - `make up && make bootstrap && make register` brings everything to RUNNING with health checks.
  - EXP-0 passes; EXP-1 visibly produces torn rows; EXP-2 reconcile = PASS; EXP-3 shows then fixes
    the collision; EXP-4 aborts within ~60s with no data loss.
  - All Go services build via multi-stage Docker; `make down` cleans up volumes.

CONSTRAINTS
  - Add healthchecks and wait-for loops; Kafka Connect and Mongo RS take time to be ready.
  - Keep it runnable on 8GB RAM. Single Kafka broker, single-node Mongo RS, small JVM heaps.
  - Comment the non-obvious bits (why rs.initiate, why wal_level=logical, why marker PK is `id`).
  Build layer by layer, verifying each before the next: (1) DBs up + schemas, (2) Kafka+Connect up,
  (3) connectors RUNNING and EXP-0 replication works, (4) gateway, (5) loadgen, (6) orchestrator,
  (7) experiment scripts. Report the verification you ran after each layer.
```

---

## Part 5 — Running it & what to watch

- `make up && make bootstrap && make register` then `make load` in another terminal.
- Watch replication lag live: `watch -n1 'docker exec source-postgres psql -U postgres -tAc "SELECT slot_name, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots;"'` — see the slot grow when you pause a sink (slot bloat, live).
- Run experiments with `make exp-1`, `make exp-2`, etc.
- The two muscle-memory moments to internalize: in EXP-1 you *see* a target order with no Mongo doc; in EXP-2 the same procedure with quiesce+marker+drain makes that impossible. Being able to say "I built this and watched the torn write happen, then watched the marker close the gap" is a far stronger interview answer than reciting the design.