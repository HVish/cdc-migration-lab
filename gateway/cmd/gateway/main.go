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
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type envName string

const (
	envSource envName = "source"
	envTarget envName = "target"
)

type tenantState struct {
	Env      envName `json:"env"`
	Readonly bool    `json:"readonly"`
}

type stores struct {
	pg    *pgxpool.Pool
	mongo *mongo.Database
}

type gateway struct {
	tenantID string

	source stores
	target stores

	mu       sync.RWMutex
	state    tenantState
	inflight int64
}

func (g *gateway) active() stores {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.state.Env == envTarget {
		return g.target
	}
	return g.source
}

func (g *gateway) getState() tenantState {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	g := &gateway{
		tenantID: getenv("TENANT_ID", "tenant42"),
		state:    tenantState{Env: envSource, Readonly: false},
	}

	var err error
	if g.source.pg, err = pgxpool.New(ctx, mustenv("SOURCE_PG_DSN")); err != nil {
		log.Fatalf("source pg: %v", err)
	}
	if g.target.pg, err = pgxpool.New(ctx, mustenv("TARGET_PG_DSN")); err != nil {
		log.Fatalf("target pg: %v", err)
	}
	mdb := getenv("MONGO_DB", "tenant_db")
	srcMongo, err := mongo.Connect(ctx, options.Client().ApplyURI(mustenv("SOURCE_MONGO_URI")))
	if err != nil {
		log.Fatalf("source mongo: %v", err)
	}
	g.source.mongo = srcMongo.Database(mdb)
	tgtMongo, err := mongo.Connect(ctx, options.Client().ApplyURI(mustenv("TARGET_MONGO_URI")))
	if err != nil {
		log.Fatalf("target mongo: %v", err)
	}
	g.target.mongo = tgtMongo.Database(mdb)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/orders", g.handleOrders)         // POST
	mux.HandleFunc("/orders/", g.handleOrderByUID)    // PATCH/GET /orders/{uid}
	mux.HandleFunc("/admin/", g.handleAdmin)          // /admin/{tenant}/...

	addr := getenv("GATEWAY_ADDR", ":8080")
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		log.Printf("gateway listening on %s (tenant=%s, env=%s)", addr, g.tenantID, g.state.Env)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

// ---------------- handlers ----------------

type createOrderReq struct {
	CustomerID string `json:"customer_id"`
	TotalCents int64  `json:"total_cents"`
}

type createOrderResp struct {
	OrderUID string `json:"order_uid"`
	OrderNo  int64  `json:"order_no"`
	Env      string `json:"env"`
}

func (g *gateway) handleOrders(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	g.mu.RLock()
	ro := g.state.Readonly
	env := g.state.Env
	g.mu.RUnlock()
	if ro {
		http.Error(w, "tenant readonly", http.StatusServiceUnavailable)
		return
	}

	var body createOrderReq
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad json: "+err.Error(), http.StatusBadRequest)
		return
	}

	atomic.AddInt64(&g.inflight, 1)
	defer atomic.AddInt64(&g.inflight, -1)

	st := g.active()
	orderID := uuid.New()
	orderUID := uuid.New()
	customerID := body.CustomerID
	if customerID == "" {
		customerID = uuid.NewString()
	}

	// Cross-store coupling: PG row + Mongo doc share order_uid. Sequential, no distributed txn.
	var orderNo int64
	err := st.pg.QueryRow(r.Context(), `
		INSERT INTO orders (id, tenant_id, order_uid, customer_id, status, total_cents)
		VALUES ($1, $2, $3, $4::uuid, 'created', $5)
		RETURNING order_no
	`, orderID, g.tenantID, orderUID, customerID, body.TotalCents).Scan(&orderNo)
	if err != nil {
		http.Error(w, "pg insert: "+err.Error(), http.StatusInternalServerError)
		return
	}

	_, err = st.mongo.Collection("order_events").InsertOne(r.Context(), bson.M{
		"_id":        uuid.NewString(),
		"order_uid":  orderUID.String(),
		"tenant_id":  g.tenantID,
		"event_type": "order.created",
		"payload":    bson.M{"total_cents": body.TotalCents, "customer_id": customerID},
		"ts":         time.Now().UTC(),
	})
	if err != nil {
		// Best-effort: PG row already written; this is the torn-write surface the lab is designed to teach.
		http.Error(w, "mongo insert: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusCreated, createOrderResp{
		OrderUID: orderUID.String(),
		OrderNo:  orderNo,
		Env:      string(env),
	})
}

func (g *gateway) handleOrderByUID(w http.ResponseWriter, r *http.Request) {
	uid := strings.TrimPrefix(r.URL.Path, "/orders/")
	if uid == "" {
		http.NotFound(w, r)
		return
	}
	switch r.Method {
	case http.MethodGet:
		g.getOrder(w, r, uid)
	case http.MethodPatch:
		g.patchOrder(w, r, uid)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

type patchOrderReq struct {
	Status string `json:"status"`
}

func (g *gateway) patchOrder(w http.ResponseWriter, r *http.Request, uid string) {
	g.mu.RLock()
	ro := g.state.Readonly
	g.mu.RUnlock()
	if ro {
		http.Error(w, "tenant readonly", http.StatusServiceUnavailable)
		return
	}

	var body patchOrderReq
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if body.Status == "" {
		http.Error(w, "status required", http.StatusBadRequest)
		return
	}

	atomic.AddInt64(&g.inflight, 1)
	defer atomic.AddInt64(&g.inflight, -1)

	st := g.active()
	tag, err := st.pg.Exec(r.Context(),
		`UPDATE orders SET status=$1 WHERE order_uid=$2`, body.Status, uid)
	if err != nil {
		http.Error(w, "pg update: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if tag.RowsAffected() == 0 {
		http.NotFound(w, r)
		return
	}
	_, err = st.mongo.Collection("order_events").InsertOne(r.Context(), bson.M{
		"_id":        uuid.NewString(),
		"order_uid":  uid,
		"tenant_id":  g.tenantID,
		"event_type": "order.status_changed",
		"payload":    bson.M{"status": body.Status},
		"ts":         time.Now().UTC(),
	})
	if err != nil {
		http.Error(w, "mongo insert: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (g *gateway) getOrder(w http.ResponseWriter, r *http.Request, uid string) {
	st := g.active()
	var (
		id, tenant, customer, status string
		orderNo, total               int64
		createdAt                    time.Time
	)
	err := st.pg.QueryRow(r.Context(), `
		SELECT id::text, tenant_id::text, COALESCE(customer_id::text,''), status, order_no, total_cents, created_at
		FROM orders WHERE order_uid=$1
	`, uid).Scan(&id, &tenant, &customer, &status, &orderNo, &total, &createdAt)
	if err != nil {
		if strings.Contains(err.Error(), "no rows") {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "pg: "+err.Error(), http.StatusInternalServerError)
		return
	}
	cur, err := st.mongo.Collection("order_events").Find(r.Context(), bson.M{"order_uid": uid})
	if err != nil {
		http.Error(w, "mongo: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer cur.Close(r.Context())
	var events []bson.M
	if err := cur.All(r.Context(), &events); err != nil {
		http.Error(w, "mongo decode: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id": id, "tenant_id": tenant, "order_uid": uid,
		"customer_id": customer, "status": status,
		"order_no": orderNo, "total_cents": total, "created_at": createdAt,
		"events": events,
	})
}

// admin routes: /admin/{tenant}, /admin/{tenant}/readonly, /admin/{tenant}/inflight, /admin/{tenant}/env
func (g *gateway) handleAdmin(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/admin/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		http.NotFound(w, r)
		return
	}
	tenant := parts[0]
	if tenant != g.tenantID {
		http.Error(w, "unknown tenant", http.StatusNotFound)
		return
	}
	sub := ""
	if len(parts) > 1 {
		sub = parts[1]
	}

	switch sub {
	case "":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"tenant":   tenant,
			"state":    g.getState(),
			"inflight": atomic.LoadInt64(&g.inflight),
		})
	case "readonly":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var body struct{ Value bool `json:"value"` }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		g.mu.Lock()
		g.state.Readonly = body.Value
		g.mu.Unlock()
		log.Printf("readonly = %v", body.Value)
		writeJSON(w, http.StatusOK, g.getState())
	case "inflight":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, map[string]int64{"count": atomic.LoadInt64(&g.inflight)})
	case "env":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var body struct{ Env string `json:"env"` }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if body.Env != string(envSource) && body.Env != string(envTarget) {
			http.Error(w, "env must be source|target", http.StatusBadRequest)
			return
		}
		g.mu.Lock()
		prev := g.state.Env
		g.state.Env = envName(body.Env)
		g.mu.Unlock()
		log.Printf("env flipped: %s -> %s", prev, body.Env)
		writeJSON(w, http.StatusOK, g.getState())
	default:
		http.NotFound(w, r)
	}
}

// ---------------- helpers ----------------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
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
		panic(fmt.Sprintf("env %s required", k))
	}
	return v
}
