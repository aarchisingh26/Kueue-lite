package controller

import (
	"bufio"
	"fmt"
	"net/http"
	"sync"

	"kueuelite/engine"
)

var preemptReasons = []engine.PreemptReason{engine.WithinQueue, engine.Reclaim, engine.FairShare}

type Metrics struct {
	mu          sync.Mutex
	admissions  int64
	preemptions map[engine.PreemptReason]int64
	queues      []engine.QueueStatus
}

func NewMetrics() *Metrics {
	return &Metrics{preemptions: map[engine.PreemptReason]int64{}}
}

func (m *Metrics) admitted() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.admissions++
}

func (m *Metrics) preempted(reason engine.PreemptReason) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.preemptions[reason]++
}

func (m *Metrics) observe(snap engine.Snapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queues = snap.Queues
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	b := bufio.NewWriter(w)
	m.write(b)
	if err := b.Flush(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (m *Metrics) write(w *bufio.Writer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fmt.Fprintln(w, "# HELP kueuelite_admissions_total Workloads admitted.")
	fmt.Fprintln(w, "# TYPE kueuelite_admissions_total counter")
	fmt.Fprintf(w, "kueuelite_admissions_total %d\n", m.admissions)
	fmt.Fprintln(w, "# HELP kueuelite_preemptions_total Workloads preempted, by reason.")
	fmt.Fprintln(w, "# TYPE kueuelite_preemptions_total counter")
	for _, r := range preemptReasons {
		fmt.Fprintf(w, "kueuelite_preemptions_total{reason=%q} %d\n", r.String(), m.preemptions[r])
	}
	fmt.Fprintln(w, "# HELP kueuelite_pending_workloads Workloads waiting for admission.")
	fmt.Fprintln(w, "# TYPE kueuelite_pending_workloads gauge")
	for _, q := range m.queues {
		fmt.Fprintf(w, "kueuelite_pending_workloads{queue=%q} %d\n", q.Name, q.Pending)
	}
	fmt.Fprintln(w, "# HELP kueuelite_usage Quota in use: cpu in cores, memory in bytes, gpu in devices.")
	fmt.Fprintln(w, "# TYPE kueuelite_usage gauge")
	for _, q := range m.queues {
		fmt.Fprintf(w, "kueuelite_usage{queue=%q,resource=\"cpu\"} %g\n", q.Name, float64(q.Usage[engine.CPU])/1000)
		fmt.Fprintf(w, "kueuelite_usage{queue=%q,resource=\"memory\"} %d\n", q.Name, q.Usage[engine.Memory])
		fmt.Fprintf(w, "kueuelite_usage{queue=%q,resource=\"gpu\"} %d\n", q.Name, q.Usage[engine.GPU])
	}
}

func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !c.synced.Load() {
			http.Error(w, "caches not synced", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	mux.Handle("GET /metrics", c.metrics)
	return mux
}
