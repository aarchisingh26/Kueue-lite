package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/cache"

	"kueuelite/engine"
)

const (
	retryBase    = 100 * time.Millisecond
	retryCap     = 10 * time.Second
	patchTimeout = 10 * time.Second
)

func (c *Controller) cycle(ctx context.Context) error {
	for {
		ds := c.eng.Schedule(time.Now())
		if len(ds) == 0 {
			break
		}
		for _, d := range ds {
			if err := c.apply(ctx, d); err != nil {
				return err
			}
		}
	}
	snap := c.eng.Snapshot()
	c.metrics.observe(snap)
	c.statuses.observe(snap)
	return nil
}

func (c *Controller) apply(ctx context.Context, d engine.Decision) error {
	t, ok := c.tracked[d.Workload]
	if !ok {
		return fmt.Errorf("decision for untracked workload %q", d.Workload)
	}
	if d.Kind == engine.Admit {
		t.admitted, t.evicting = true, false
		c.metrics.admitted()
		slog.Info("admitted", "workload", d.Workload, "queue", t.queue, "borrowing", d.Borrowing)
	} else {
		t.evicting = true
		c.metrics.preempted(d.Reason)
		slog.Info("preempting", "workload", d.Workload, "queue", t.queue, "reason", d.Reason.String())
	}
	return c.patchDecision(ctx, d.Workload, d.Kind, 0)
}

type objectPatch struct {
	Metadata *metadataPatch `json:"metadata,omitempty"`
	Spec     specPatch      `json:"spec"`
}

type metadataPatch struct {
	Annotations map[string]string `json:"annotations"`
}

type specPatch struct {
	Suspend bool `json:"suspend"`
}

func (c *Controller) patchDecision(ctx context.Context, id engine.WorkloadID, kind engine.DecisionKind, attempt int) error {
	p := objectPatch{Spec: specPatch{Suspend: true}}
	if kind == engine.Admit {
		p = objectPatch{
			Metadata: &metadataPatch{Annotations: map[string]string{AdmittedAnnotation: c.tracked[id].queue}},
			Spec:     specPatch{Suspend: false},
		}
	}
	err := c.patchJob(ctx, string(id), p)
	switch {
	case err == nil:
		return nil
	case apierrors.IsNotFound(err):
		return c.finish(id)
	}
	delay := c.retries.add(id, kind, attempt, time.Now())
	slog.Warn("patch job failed", "workload", id, "attempt", attempt, "retryIn", delay.String(), "err", err)
	return nil
}

func (c *Controller) patchJob(ctx context.Context, key string, p objectPatch) error {
	ns, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return err
	}
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, patchTimeout)
	defer cancel()
	_, err = c.kube.BatchV1().Jobs(ns).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

func (c *Controller) suspend(ctx context.Context, job *batchv1.Job) {
	key := job.Namespace + "/" + job.Name
	if err := c.patchJob(ctx, key, objectPatch{Spec: specPatch{Suspend: true}}); err != nil {
		slog.Warn("suspend unadmitted job", "job", key, "err", err)
		return
	}
	slog.Info("suspended unadmitted job", "job", key)
}

func (c *Controller) retryDue(ctx context.Context) error {
	for _, r := range c.retries.due(time.Now()) {
		t, ok := c.tracked[r.id]
		if !ok || (r.kind == engine.Admit && (!t.admitted || t.evicting)) || (r.kind == engine.Preempt && !t.evicting) {
			continue
		}
		if err := c.patchDecision(ctx, r.id, r.kind, r.attempt+1); err != nil {
			return err
		}
	}
	return nil
}

type retry struct {
	id      engine.WorkloadID
	kind    engine.DecisionKind
	attempt int
	at      time.Time
}

type retryQueue struct {
	items map[engine.WorkloadID]retry
	timer *time.Timer
}

func backoff(attempt int) time.Duration {
	if attempt >= 7 {
		return retryCap
	}
	return min(retryBase<<attempt, retryCap)
}

func (q *retryQueue) add(id engine.WorkloadID, kind engine.DecisionKind, attempt int, now time.Time) time.Duration {
	if q.items == nil {
		q.items = map[engine.WorkloadID]retry{}
	}
	delay := backoff(attempt)
	q.items[id] = retry{id: id, kind: kind, attempt: attempt, at: now.Add(delay)}
	q.arm(now)
	return delay
}

func (q *retryQueue) forget(id engine.WorkloadID) {
	delete(q.items, id)
}

func (q *retryQueue) ready() <-chan time.Time {
	if q.timer == nil {
		return nil
	}
	return q.timer.C
}

func (q *retryQueue) due(now time.Time) []retry {
	var out []retry
	for id, r := range q.items {
		if !r.at.After(now) {
			out = append(out, r)
			delete(q.items, id)
		}
	}
	slices.SortFunc(out, func(a, b retry) int { return a.at.Compare(b.at) })
	q.arm(now)
	return out
}

func (q *retryQueue) arm(now time.Time) {
	if len(q.items) == 0 {
		if q.timer != nil {
			q.timer.Stop()
		}
		return
	}
	var next time.Time
	for _, r := range q.items {
		if next.IsZero() || r.at.Before(next) {
			next = r.at
		}
	}
	if q.timer == nil {
		q.timer = time.NewTimer(next.Sub(now))
		return
	}
	q.timer.Reset(next.Sub(now))
}

type statusWriter struct {
	latest  map[string]engine.QueueStatus
	written map[string]engine.QueueStatus
	dirty   map[string]bool
}

func newStatusWriter() statusWriter {
	return statusWriter{latest: map[string]engine.QueueStatus{}, written: map[string]engine.QueueStatus{}, dirty: map[string]bool{}}
}

func (s *statusWriter) observe(snap engine.Snapshot) {
	for _, q := range snap.Queues {
		s.latest[q.Name] = q
		if w, ok := s.written[q.Name]; !ok || w.Pending != q.Pending || w.Admitted != q.Admitted || w.Usage != q.Usage {
			s.dirty[q.Name] = true
		}
	}
}

func (s *statusWriter) forget(name string) {
	delete(s.latest, name)
	delete(s.written, name)
	delete(s.dirty, name)
}

type statusPatch struct {
	Status ClusterQueueStatus `json:"status"`
}

func (s *statusWriter) flush(ctx context.Context, dyn dynamic.Interface) {
	for name := range s.dirty {
		q := s.latest[name]
		body, err := json.Marshal(statusPatch{Status: ClusterQueueStatus{Pending: q.Pending, Admitted: q.Admitted, Usage: resourceListOf(q.Usage)}})
		if err == nil {
			pctx, cancel := context.WithTimeout(ctx, patchTimeout)
			_, err = dyn.Resource(ClusterQueueGVR).Patch(pctx, name, types.MergePatchType, body, metav1.PatchOptions{}, "status")
			cancel()
		}
		if err != nil {
			slog.Warn("write cluster queue status", "queue", name, "err", err)
			continue
		}
		s.written[name] = q
		delete(s.dirty, name)
	}
}
