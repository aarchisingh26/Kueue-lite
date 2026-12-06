package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func (h *harness) runLoop(ctx context.Context) func() {
	h.t.Helper()
	h.must(h.c.resync(ctx))
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := h.c.loop(ctx); err != nil {
			h.t.Errorf("loop: %v", err)
		}
	})
	return wg.Wait
}

func (h *harness) submitViaEvent(name string, created int) {
	h.t.Helper()
	j := testJob(name, created, "100m", true, nil)
	_, err := h.kube.BatchV1().Jobs("team-a").Create(context.Background(), j, metav1.CreateOptions{})
	h.must(err)
	h.must(h.c.jobs.GetStore().Add(h.get(name)))
	h.c.events <- event{kind: jobEvent, key: "team-a/" + name}
}

func TestStatusCoalescing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, cpuQueue("q", "10", ""))
		ctx, cancel := context.WithCancel(context.Background())
		wait := h.runLoop(ctx)
		for i := range 5 {
			h.submitViaEvent(fmt.Sprintf("burst-%d", i), i)
			synctest.Wait()
		}
		if n := patches(h.dyn.Actions(), "status"); n != 0 {
			t.Errorf("got %d status writes before the first tick, want 0", n)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if n := patches(h.dyn.Actions(), "status"); n != 1 {
			t.Errorf("got %d status writes after one tick, want 1", n)
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if n := patches(h.dyn.Actions(), "status"); n != 1 {
			t.Errorf("got %d status writes with no changes, want still 1", n)
		}
		h.submitViaEvent("late", 10)
		time.Sleep(time.Second)
		synctest.Wait()
		if n := patches(h.dyn.Actions(), "status"); n != 2 {
			t.Errorf("got %d status writes after a change, want 2", n)
		}
		cancel()
		wait()
	})
}

func TestPatchRetriedWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, cpuQueue("q", "10", ""))
		var attempts []time.Time
		h.kube.PrependReactor("patch", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
			attempts = append(attempts, time.Now())
			if len(attempts) <= 3 {
				return true, nil, errors.New("apiserver unavailable")
			}
			return false, nil, nil
		})
		ctx, cancel := context.WithCancel(context.Background())
		wait := h.runLoop(ctx)
		h.submitViaEvent("flaky", 0)
		time.Sleep(time.Minute)
		synctest.Wait()
		cancel()
		wait()
		if len(attempts) != 4 {
			t.Fatalf("got %d patch attempts, want 4", len(attempts))
		}
		for i, want := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond} {
			if got := attempts[i+1].Sub(attempts[i]); got != want {
				t.Errorf("gap %d: got %s, want %s", i, got, want)
			}
		}
		wantSuspended(t, h.get("flaky"), false)
	})
}

func TestBackoffCaps(t *testing.T) {
	tests := []struct {
		attempt int
		want    time.Duration
	}{{0, 100 * time.Millisecond}, {3, 800 * time.Millisecond}, {6, 6400 * time.Millisecond}, {7, 10 * time.Second}, {60, 10 * time.Second}}
	for _, tc := range tests {
		t.Run(fmt.Sprint(tc.attempt), func(t *testing.T) {
			if got := backoff(tc.attempt); got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestMetricsAndHealth(t *testing.T) {
	h := newHarness(t, cpuQueue("q", "1", ""), testJob("a", 0, "500m", true, nil), testJob("b", 1, "800m", true, nil))
	srv := httptest.NewServer(h.c.Handler())
	defer srv.Close()
	if code := get(t, srv.URL+"/healthz").code; code != 503 {
		t.Errorf("got healthz %d before sync, want 503", code)
	}
	h.must(h.c.resync(context.Background()))
	h.c.synced.Store(true)
	if code := get(t, srv.URL+"/healthz").code; code != 200 {
		t.Errorf("got healthz %d after sync, want 200", code)
	}
	body := get(t, srv.URL+"/metrics").body
	for _, want := range []string{
		"kueuelite_admissions_total 1\n",
		"kueuelite_preemptions_total{reason=\"Reclaim\"} 0\n",
		"kueuelite_pending_workloads{queue=\"q\"} 1\n",
		"kueuelite_usage{queue=\"q\",resource=\"cpu\"} 0.5\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("got metrics:\n%s\nwant a line %q", body, want)
		}
	}
}

type response struct {
	code int
	body string
}

func get(t *testing.T, url string) response {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response{code: resp.StatusCode, body: string(b)}
}
