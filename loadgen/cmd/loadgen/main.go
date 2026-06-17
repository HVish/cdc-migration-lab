package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Generates correlated writes against the gateway: ~70% POST, ~25% PATCH, ~5% GET.
// Keeps a small ring of recently created order_uids so PATCH/GET hit real orders.

type ring struct {
	mu   sync.Mutex
	buf  []string
	cap  int
	rand *rand.Rand
}

func newRing(c int) *ring {
	return &ring{buf: make([]string, 0, c), cap: c, rand: rand.New(rand.NewSource(time.Now().UnixNano()))}
}
func (r *ring) push(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.buf) < r.cap {
		r.buf = append(r.buf, s)
		return
	}
	r.buf[r.rand.Intn(r.cap)] = s
}
func (r *ring) pick() (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.buf) == 0 {
		return "", false
	}
	return r.buf[r.rand.Intn(len(r.buf))], true
}

func main() {
	var (
		gateway string
		qps     float64
		burst   int
	)
	flag.StringVar(&gateway, "gateway", getenv("GATEWAY_URL", "http://gateway:8080"), "gateway base URL")
	flag.Float64Var(&qps, "qps", envFloat("QPS", 3.0), "target requests/sec")
	flag.IntVar(&burst, "burst", 0, "if >0: emit this many extra ops as a backlog burst at start")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	r := newRing(256)
	client := &http.Client{Timeout: 5 * time.Second}
	var ok, fail int64

	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				log.Printf("ok=%d fail=%d", atomic.LoadInt64(&ok), atomic.LoadInt64(&fail))
			}
		}
	}()

	emit := func() {
		dice := rand.Intn(100)
		switch {
		case dice < 70:
			doCreate(ctx, client, gateway, r, &ok, &fail)
		case dice < 95:
			if uid, has := r.pick(); has {
				doPatch(ctx, client, gateway, uid, &ok, &fail)
			} else {
				doCreate(ctx, client, gateway, r, &ok, &fail)
			}
		default:
			if uid, has := r.pick(); has {
				doGet(ctx, client, gateway, uid, &ok, &fail)
			} else {
				doCreate(ctx, client, gateway, r, &ok, &fail)
			}
		}
	}

	for i := 0; i < burst; i++ {
		emit()
	}

	interval := time.Duration(float64(time.Second) / qps)
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	log.Printf("loadgen → %s @ %.2f QPS", gateway, qps)
	for {
		select {
		case <-ctx.Done():
			log.Printf("done; ok=%d fail=%d", ok, fail)
			return
		case <-t.C:
			emit()
		}
	}
}

func doCreate(ctx context.Context, c *http.Client, base string, r *ring, ok, fail *int64) {
	body, _ := json.Marshal(map[string]any{
		"customer_id":  "",
		"total_cents":  int64(rand.Intn(50000) + 100),
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/orders", bytes.NewReader(body))
	req.Header.Set("content-type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		atomic.AddInt64(fail, 1)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, resp.Body)
		atomic.AddInt64(fail, 1)
		return
	}
	var out struct {
		OrderUID string `json:"order_uid"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if out.OrderUID != "" {
		r.push(out.OrderUID)
	}
	atomic.AddInt64(ok, 1)
}

func doPatch(ctx context.Context, c *http.Client, base, uid string, ok, fail *int64) {
	statuses := []string{"paid", "shipped", "delivered", "cancelled"}
	body, _ := json.Marshal(map[string]string{"status": statuses[rand.Intn(len(statuses))]})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPatch, base+"/orders/"+uid, bytes.NewReader(body))
	req.Header.Set("content-type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		atomic.AddInt64(fail, 1)
		return
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		atomic.AddInt64(fail, 1)
		return
	}
	atomic.AddInt64(ok, 1)
}

func doGet(ctx context.Context, c *http.Client, base, uid string, ok, fail *int64) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/orders/"+uid, nil)
	resp, err := c.Do(req)
	if err != nil {
		atomic.AddInt64(fail, 1)
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		atomic.AddInt64(fail, 1)
		return
	}
	atomic.AddInt64(ok, 1)
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
func envFloat(k string, def float64) float64 {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		fmt.Fprintf(os.Stderr, "bad %s=%q, using %v\n", k, v, def)
		return def
	}
	return f
}
