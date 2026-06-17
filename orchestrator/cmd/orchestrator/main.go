package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"golang.org/x/sync/errgroup"
)

// orchestrator implements the quiesce -> marker -> drain -> flip cutover.
// The interesting parts:
//   - readonly is set BEFORE we drain inflight, so any new write is refused.
//   - the marker write goes to SOURCE only, then we wait for CDC to propagate it
//     to BOTH target stores. This is the "drain" signal that proves the pipeline
//     has caught up past every write committed before readonly began.
//   - advanceSequences bumps target's human-facing order_no past source's max +1000;
//     UUID PKs are fine on their own but env-scoped sequences are the trap.
//   - everything between readonly-on and flip is wrapped in a 60s budget.
//     If anything fails we lift readonly, leave env on source, exit non-zero.

func main() {
	// All defers (incl. readonly lift, pool closes) must fire before process exit.
	// os.Exit skips defers, so we wrap everything in realMain() and exit with its rc.
	os.Exit(realMain())
}

func realMain() int {
	if len(os.Args) < 2 {
		fatal("usage: orchestrator cutover --tenant <id> --to {source|target} [--reverse]")
	}
	if os.Args[1] != "cutover" {
		fatal("unknown subcommand: " + os.Args[1])
	}

	fs := flag.NewFlagSet("cutover", flag.ExitOnError)
	tenant := fs.String("tenant", getenv("TENANT_ID", "tenant42"), "tenant id")
	to := fs.String("to", "target", "destination env: source|target")
	reverse := fs.Bool("reverse", false, "swap source/target roles (alias for --to source)")
	budget := fs.Duration("budget", 60*time.Second, "total budget for the cutover (excl. final readonly lift)")
	skipAdvance := fs.Bool("skip-advance", false, "skip the sequence-advance step (for EXP-3 to demonstrate the collision)")
	_ = fs.Parse(os.Args[2:])

	if *reverse {
		*to = "source"
	}
	if *to != "source" && *to != "target" {
		fatal("--to must be source|target")
	}

	gateway := mustenv("GATEWAY_URL")
	mdb := getenv("MONGO_DB", "tenant_db")

	srcDSN := mustenv("SOURCE_PG_DSN")
	tgtDSN := mustenv("TARGET_PG_DSN")
	srcMongoURI := mustenv("SOURCE_MONGO_URI")
	tgtMongoURI := mustenv("TARGET_MONGO_URI")

	// Whichever env is currently active is "src" for this cutover.
	curEnv := otherOf(*to)
	srcEnv := curEnv
	dstEnv := *to

	if srcEnv == "target" {
		srcDSN, tgtDSN = tgtDSN, srcDSN
		srcMongoURI, tgtMongoURI = tgtMongoURI, srcMongoURI
	}

	log.Printf("cutover %s -> %s for tenant=%s (budget=%s)", srcEnv, dstEnv, *tenant, *budget)

	ctxOuter := context.Background()
	srcPG, err := pgxpool.New(ctxOuter, srcDSN)
	if err != nil {
		fatal("source pg: " + err.Error())
	}
	defer srcPG.Close()
	tgtPG, err := pgxpool.New(ctxOuter, tgtDSN)
	if err != nil {
		fatal("target pg: " + err.Error())
	}
	defer tgtPG.Close()

	srcMongoClient, err := mongo.Connect(ctxOuter, options.Client().ApplyURI(srcMongoURI))
	if err != nil {
		fatal("source mongo: " + err.Error())
	}
	defer srcMongoClient.Disconnect(ctxOuter)
	tgtMongoClient, err := mongo.Connect(ctxOuter, options.Client().ApplyURI(tgtMongoURI))
	if err != nil {
		fatal("target mongo: " + err.Error())
	}
	defer tgtMongoClient.Disconnect(ctxOuter)

	srcMongo := srcMongoClient.Database(mdb)
	tgtMongo := tgtMongoClient.Database(mdb)

	adm := &admin{base: gateway, tenant: *tenant}

	// Step 1: read-only. The clock starts here.
	if err := adm.setReadonly(ctxOuter, true); err != nil {
		fatal("set readonly: " + err.Error())
	}

	// Always lift readonly when we exit (success or abort).
	defer func() {
		liftCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		if err := adm.setReadonly(liftCtx, false); err != nil {
			log.Printf("WARN: failed to lift readonly: %v", err)
		} else {
			log.Printf("readonly lifted")
		}
	}()

	ctx, cancel := context.WithTimeout(ctxOuter, *budget)
	defer cancel()

	if err := run(ctx, adm, srcPG, tgtPG, srcMongo, tgtMongo, dstEnv, *skipAdvance); err != nil {
		log.Printf("ABORT: %v", err)
		return 1
	}

	log.Printf("CUTOVER COMPLETE; env now %s", dstEnv)
	return 0
}

func run(ctx context.Context, adm *admin, srcPG, tgtPG *pgxpool.Pool, srcMongo, tgtMongo *mongo.Database, dstEnv string, skipAdvance bool) error {
	// Step 2: drain inflight.
	log.Printf("draining inflight…")
	if err := pollUntil(ctx, 200*time.Millisecond, func() (bool, error) {
		n, err := adm.inflight(ctx)
		if err != nil {
			return false, err
		}
		return n == 0, nil
	}); err != nil {
		return fmt.Errorf("drain: %w", err)
	}
	log.Printf("inflight=0")

	// Step 3: write marker to SOURCE pg + SOURCE mongo with the same UUID id.
	markerID := uuid.New()
	now := time.Now().UTC()
	if _, err := srcPG.Exec(ctx,
		`INSERT INTO _migration_marker (id, emitted_at) VALUES ($1,$2)`, markerID, now); err != nil {
		return fmt.Errorf("pg marker write: %w", err)
	}
	if _, err := srcMongo.Collection("_migration_marker").InsertOne(ctx, bson.M{
		"_id":         markerID.String(),
		"emitted_at":  now,
	}); err != nil {
		return fmt.Errorf("mongo marker write: %w", err)
	}
	log.Printf("marker emitted id=%s", markerID)

	// Step 4: wait for the marker to appear on BOTH target stores.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return pollUntil(gctx, 200*time.Millisecond, func() (bool, error) {
			var n int
			if err := tgtPG.QueryRow(gctx,
				`SELECT count(*) FROM _migration_marker WHERE id=$1`, markerID).Scan(&n); err != nil {
				return false, err
			}
			return n == 1, nil
		})
	})
	g.Go(func() error {
		return pollUntil(gctx, 200*time.Millisecond, func() (bool, error) {
			n, err := tgtMongo.Collection("_migration_marker").CountDocuments(gctx, bson.M{"_id": markerID.String()})
			if err != nil {
				return false, err
			}
			return n == 1, nil
		})
	})
	if err := g.Wait(); err != nil {
		return fmt.Errorf("marker drain: %w", err)
	}
	log.Printf("marker visible on both targets — CDC has caught up")

	// Step 5: lightweight reconcile — order counts must match.
	if err := reconcileCounts(ctx, srcPG, tgtPG, srcMongo, tgtMongo); err != nil {
		return fmt.Errorf("reconcile: %w", err)
	}

	// Step 6: advance the human-facing sequence on target (the EXP-3 lesson).
	if skipAdvance {
		log.Printf("WARN: --skip-advance set; target sequence NOT advanced (EXP-3 will collide)")
	} else if err := advanceSequences(ctx, srcPG, tgtPG); err != nil {
		return fmt.Errorf("advance sequences: %w", err)
	}

	// Step 7: flip the gateway map.
	if err := adm.setEnv(ctx, dstEnv); err != nil {
		return fmt.Errorf("flip env: %w", err)
	}

	return nil
}

func reconcileCounts(ctx context.Context, srcPG, tgtPG *pgxpool.Pool, srcMongo, tgtMongo *mongo.Database) error {
	var s1, t1, s2, t2 int64
	if err := srcPG.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&s1); err != nil {
		return err
	}
	if err := tgtPG.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&t1); err != nil {
		return err
	}
	if s1 != t1 {
		return fmt.Errorf("pg orders count mismatch: src=%d tgt=%d", s1, t1)
	}
	var err error
	if s2, err = srcMongo.Collection("order_events").CountDocuments(ctx, bson.M{}); err != nil {
		return err
	}
	if t2, err = tgtMongo.Collection("order_events").CountDocuments(ctx, bson.M{}); err != nil {
		return err
	}
	if s2 != t2 {
		return fmt.Errorf("mongo order_events count mismatch: src=%d tgt=%d", s2, t2)
	}
	log.Printf("reconcile OK: orders=%d events=%d", s1, s2)
	return nil
}

// advanceSequences bumps target's orders.order_no sequence past source's max+1000.
// PK collisions wouldn't happen on UUIDs; this protects the human-facing serial.
func advanceSequences(ctx context.Context, srcPG, tgtPG *pgxpool.Pool) error {
	var maxNo int64
	if err := srcPG.QueryRow(ctx, `SELECT COALESCE(MAX(order_no),0) FROM orders`).Scan(&maxNo); err != nil {
		return err
	}
	bump := maxNo + 1000
	if _, err := tgtPG.Exec(ctx,
		`SELECT setval(pg_get_serial_sequence('orders','order_no'), $1, true)`, bump); err != nil {
		return err
	}
	log.Printf("target orders.order_no sequence advanced to %d (src max=%d)", bump, maxNo)
	return nil
}

// ---------------- admin client ----------------

type admin struct {
	base   string
	tenant string
}

func (a *admin) setReadonly(ctx context.Context, v bool) error {
	body, _ := json.Marshal(map[string]bool{"value": v})
	return a.post(ctx, "/admin/"+a.tenant+"/readonly", body)
}
func (a *admin) setEnv(ctx context.Context, env string) error {
	body, _ := json.Marshal(map[string]string{"env": env})
	return a.post(ctx, "/admin/"+a.tenant+"/env", body)
}
func (a *admin) inflight(ctx context.Context) (int64, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, a.base+"/admin/"+a.tenant+"/inflight", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("inflight %d: %s", resp.StatusCode, b)
	}
	var out struct{ Count int64 `json:"count"` }
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return 0, err
	}
	return out.Count, nil
}
func (a *admin) post(ctx context.Context, path string, body []byte) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, a.base+path, bytes.NewReader(body))
	req.Header.Set("content-type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("POST %s -> %d: %s", path, resp.StatusCode, b)
	}
	return nil
}

// ---------------- helpers ----------------

func pollUntil(ctx context.Context, every time.Duration, check func() (bool, error)) error {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		ok, err := check()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

func otherOf(env string) string {
	if env == "target" {
		return "source"
	}
	return "target"
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func mustenv(k string) string {
	v := os.Getenv(k)
	if v == "" {
		fatal("env var required: " + k)
	}
	return v
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, msg)
	os.Exit(2)
}
