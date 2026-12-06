package engine

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

func checkInvariants(e *Engine) error {
	seen := 0
	for name, q := range e.queues {
		if err := checkQueue(e, q); err != nil {
			return fmt.Errorf("queue %q: %w", name, err)
		}
		seen += len(q.pending) + len(q.parked) + len(q.running)
	}
	if seen != len(e.workloads) {
		return fmt.Errorf("queues hold %d workloads, engine tracks %d", seen, len(e.workloads))
	}
	for id, en := range e.workloads {
		if err := checkLinks(e, en); err != nil {
			return fmt.Errorf("workload %q: %w", id, err)
		}
	}
	for id, n := range e.nominated {
		if e.workloads[id] != n || n.phase != phasePending {
			return fmt.Errorf("nominated %q is not a pending workload", id)
		}
	}
	return checkLimits(e)
}

func checkQueue(e *Engine, q *queue) error {
	var usage Vector
	for id, en := range q.running {
		if en.phase != phaseAdmitted && en.phase != phaseEvicting {
			return fmt.Errorf("running %q has phase %d", id, en.phase)
		}
		if e.workloads[id] != en || en.w.Queue != q.spec.Name {
			return fmt.Errorf("running %q is not owned by this queue", id)
		}
		usage = usage.Add(en.w.Request)
	}
	if usage != q.usage {
		return fmt.Errorf("usage %v, sum of running %v", q.usage, usage)
	}
	for id, en := range q.parked {
		if en.phase != phaseParked || e.workloads[id] != en || en.w.Queue != q.spec.Name {
			return fmt.Errorf("parked %q is inconsistent", id)
		}
	}
	for i, en := range q.pending {
		if en.phase != phasePending || en.index != i || e.workloads[en.w.ID] != en || en.w.Queue != q.spec.Name {
			return fmt.Errorf("pending %q at %d is inconsistent", en.w.ID, i)
		}
		if i > 0 && before(en, q.pending[(i-1)/2]) {
			return fmt.Errorf("heap order broken at %d", i)
		}
	}
	return nil
}

func checkLinks(e *Engine, en *entry) error {
	if en.phase == phaseEvicting && en.preemptor != nil && !slices.Contains(en.preemptor.victims, en) {
		return fmt.Errorf("preemptor does not list it as a victim")
	}
	if en.phase != phaseEvicting && en.preemptor != nil {
		return fmt.Errorf("non-evicting workload has a preemptor")
	}
	for _, v := range en.victims {
		if v.preemptor != en || v.phase != phaseEvicting || e.workloads[v.w.ID] != v {
			return fmt.Errorf("victim %q is inconsistent", v.w.ID)
		}
	}
	return nil
}

func checkLimits(e *Engine) error {
	for _, q := range e.queues {
		if q.deleted {
			continue
		}
		if !q.usage.LessEq(q.spec.Nominal.Add(q.spec.BorrowingLimit)) {
			return fmt.Errorf("queue %q usage %v over its limit", q.spec.Name, q.usage)
		}
		usage, capacity := e.cohortUsage(q)
		if !usage.LessEq(capacity) {
			return fmt.Errorf("cohort of %q usage %v over capacity %v", q.spec.Name, usage, capacity)
		}
	}
	return nil
}

type fuzzer struct {
	t      *testing.T
	e      *Engine
	rng    *rand.Rand
	queues []string
	ids    []WorkloadID
	next   int
	now    int
}

func (f *fuzzer) step() {
	switch n := f.rng.IntN(100); {
	case n < 35:
		f.submit()
	case n < 65:
		f.now++
		f.e.Schedule(at(f.now))
	case n < 90:
		f.finish()
	default:
		f.release()
	}
}

func (f *fuzzer) submit() {
	f.next++
	id := WorkloadID(fmt.Sprintf("w%05d", f.next))
	req := Vector{f.rng.Int64N(8000), f.rng.Int64N(32 << 30), f.rng.Int64N(5)}
	q := f.queues[f.rng.IntN(len(f.queues))]
	prio := int32(f.rng.IntN(3))
	if err := f.e.Submit(Workload{ID: id, Queue: q, Priority: prio, Created: at(f.now), Request: req}); err != nil {
		f.t.Fatal(err)
	}
	f.ids = append(f.ids, id)
}

func (f *fuzzer) finish() {
	if len(f.ids) == 0 {
		return
	}
	i := f.rng.IntN(len(f.ids))
	if err := f.e.Finish(f.ids[i]); err != nil {
		f.t.Fatal(err)
	}
	f.ids = slices.Delete(f.ids, i, i+1)
}

func (f *fuzzer) release() {
	var evicting []WorkloadID
	for _, id := range f.ids {
		if f.e.workloads[id].phase == phaseEvicting {
			evicting = append(evicting, id)
		}
	}
	if len(evicting) == 0 {
		return
	}
	if err := f.e.Release(evicting[f.rng.IntN(len(evicting))]); err != nil {
		f.t.Fatal(err)
	}
}

func fuzzQueues() []ClusterQueue {
	quota := Vector{16000, 64 << 30, 8}
	all := PreemptionPolicy{WithinQueue: WithinQueueLowerPriority, ReclaimWithinCohort: ReclaimAny, FairShare: true}
	return []ClusterQueue{
		{Name: "a", Cohort: "research", Nominal: quota, BorrowingLimit: UnlimitedVector(), Weight: 1, Preemption: all},
		{Name: "b", Cohort: "research", Nominal: quota, BorrowingLimit: Vector{8000, 32 << 30, 4}, Weight: 2,
			Preemption: PreemptionPolicy{ReclaimWithinCohort: ReclaimAny}},
		{Name: "c", Cohort: "research", Nominal: Vector{4000, 16 << 30, 0}, Weight: 1},
		{Name: "d", Nominal: quota, BorrowingLimit: UnlimitedVector(), Weight: 1, Preemption: all},
	}
}

func TestRandomizedInvariants(t *testing.T) {
	for seed := range uint64(20) {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Parallel()
			f := &fuzzer{t: t, e: New(Config{}), rng: rand.New(rand.NewPCG(seed, 1))}
			for _, q := range fuzzQueues() {
				mustUpsert(t, f.e, q)
				f.queues = append(f.queues, q.Name)
			}
			for op := range 10000 {
				f.step()
				if err := checkInvariants(f.e); err != nil {
					t.Fatalf("op %d: %v", op, err)
				}
			}
		})
	}
}
