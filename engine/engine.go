package engine

import (
	"fmt"
	"slices"
	"strings"
)

type Engine struct {
	cfg       Config
	queues    map[string]*queue
	workloads map[WorkloadID]*entry
	nominated map[WorkloadID]*entry
	admitSeq  uint64
}

func New(cfg Config) *Engine {
	return &Engine{
		cfg:       cfg,
		queues:    map[string]*queue{},
		workloads: map[WorkloadID]*entry{},
		nominated: map[WorkloadID]*entry{},
	}
}

func (e *Engine) UpsertQueue(spec ClusterQueue) error {
	if spec.Name == "" {
		return fmt.Errorf("upsert queue: empty name")
	}
	if spec.Weight < 1 {
		return fmt.Errorf("upsert queue %q: weight %d is below 1", spec.Name, spec.Weight)
	}
	for r := range spec.Nominal {
		if spec.Nominal[r] < 0 || spec.BorrowingLimit[r] < 0 {
			return fmt.Errorf("upsert queue %q: negative %s quota", spec.Name, Resource(r))
		}
	}
	q, ok := e.queues[spec.Name]
	if !ok {
		e.queues[spec.Name] = newQueue(spec)
		return nil
	}
	old := q.spec
	q.spec = spec
	q.deleted = false
	e.unparkCohort(old)
	e.unparkCohort(spec)
	return nil
}

func (e *Engine) DeleteQueue(name string) error {
	q, ok := e.liveQueue(name)
	if !ok {
		return fmt.Errorf("delete queue %q: %w", name, ErrUnknownQueue)
	}
	q.deleted = true
	for id, n := range e.nominated {
		if n.w.Queue == name {
			delete(e.nominated, id)
		}
	}
	e.unparkCohort(q.spec)
	e.collect(q)
	return nil
}

func (e *Engine) Submit(w Workload) error {
	q, err := e.register(w)
	if err != nil {
		return fmt.Errorf("submit %q: %w", w.ID, err)
	}
	q.enqueue(e.workloads[w.ID])
	return nil
}

func (e *Engine) Restore(w Workload) error {
	return e.restore(w, phaseAdmitted)
}

func (e *Engine) RestoreEvicting(w Workload) error {
	return e.restore(w, phaseEvicting)
}

func (e *Engine) restore(w Workload, p phase) error {
	q, err := e.register(w)
	if err != nil {
		return fmt.Errorf("restore %q: %w", w.ID, err)
	}
	en := e.workloads[w.ID]
	e.admitSeq++
	en.admitSeq = e.admitSeq
	q.charge(en, p)
	return nil
}

func (e *Engine) register(w Workload) (*queue, error) {
	q, ok := e.liveQueue(w.Queue)
	if !ok {
		return nil, fmt.Errorf("queue %q: %w", w.Queue, ErrUnknownQueue)
	}
	if _, dup := e.workloads[w.ID]; dup {
		return nil, ErrDuplicateWorkload
	}
	e.workloads[w.ID] = &entry{w: w, index: -1}
	return q, nil
}

func (e *Engine) Finish(id WorkloadID) error {
	en, ok := e.workloads[id]
	if !ok {
		return fmt.Errorf("finish %q: %w", id, ErrUnknownWorkload)
	}
	q := e.queues[en.w.Queue]
	q.remove(en)
	delete(e.workloads, id)
	delete(e.nominated, id)
	e.detach(en)
	for _, v := range en.victims {
		v.preemptor = nil
	}
	e.unparkCohort(q.spec)
	e.collect(q)
	return nil
}

func (e *Engine) Release(id WorkloadID) error {
	en, ok := e.workloads[id]
	if !ok {
		return fmt.Errorf("release %q: %w", id, ErrUnknownWorkload)
	}
	if en.phase != phaseEvicting {
		return fmt.Errorf("release %q: %w", id, ErrNotEvicting)
	}
	q := e.queues[en.w.Queue]
	q.uncharge(en)
	q.enqueue(en)
	e.detach(en)
	e.unparkCohort(q.spec)
	return nil
}

func (e *Engine) detach(v *entry) {
	p := v.preemptor
	if p == nil {
		return
	}
	v.preemptor = nil
	p.victims = slices.DeleteFunc(p.victims, func(x *entry) bool { return x == v })
}

func (e *Engine) liveQueue(name string) (*queue, bool) {
	q, ok := e.queues[name]
	if !ok || q.deleted {
		return nil, false
	}
	return q, true
}

func (e *Engine) collect(q *queue) {
	if q.deleted && q.empty() {
		delete(e.queues, q.spec.Name)
	}
}

func (e *Engine) Snapshot() Snapshot {
	var s Snapshot
	for _, q := range e.queues {
		if q.deleted {
			continue
		}
		s.Queues = append(s.Queues, QueueStatus{
			Name:          q.spec.Name,
			Cohort:        q.spec.Cohort,
			Pending:       len(q.pending) + len(q.parked),
			Admitted:      len(q.running),
			Usage:         q.usage,
			DominantShare: e.dominantShare(q, q.usage),
		})
	}
	slices.SortFunc(s.Queues, func(a, b QueueStatus) int { return strings.Compare(a.Name, b.Name) })
	return s
}
