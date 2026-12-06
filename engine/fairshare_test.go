package engine

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

func fairQueue(name string, nominal Vector, weight int64) ClusterQueue {
	q := cohortQueue(name, nominal, UnlimitedVector())
	q.Weight = weight
	q.Preemption = PreemptionPolicy{ReclaimWithinCohort: ReclaimAny, FairShare: true}
	return q
}

func releaseAll(t *testing.T, e *Engine, ds []Decision) {
	t.Helper()
	for _, d := range ds {
		if d.Kind != Preempt {
			continue
		}
		if err := e.Release(d.Workload); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWeightedSplitOfLentCapacity(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, fairQueue("lender", gpus(12), 1), fairQueue("a", gpus(0), 1), fairQueue("b", gpus(0), 2))
	for i := range 20 {
		mustSubmit(t, e,
			wl(fmt.Sprintf("a%02d", i), "a", 0, i, gpus(1)),
			wl(fmt.Sprintf("b%02d", i), "b", 0, i, gpus(1)),
		)
	}
	for now := 0; now < 100; now++ {
		ds := drain(e, at(now))
		if len(ds) == 0 {
			break
		}
		releaseAll(t, e, ds)
	}
	if ds := drain(e, at(100)); len(ds) != 0 {
		t.Fatalf("got %+v, want a stable split", ds)
	}
	a, b := e.queues["a"].usage[GPU], e.queues["b"].usage[GPU]
	if a != 4 || b != 8 {
		t.Errorf("got split %d:%d, want 4:8", a, b)
	}
}

func TestHeadsOrderedByDominantShare(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, fairQueue("a", gpus(2), 1), fairQueue("b", gpus(2), 1), fairQueue("lender", gpus(4), 1))
	admitAll(t, e, 0, wl("a0", "a", 0, 0, gpus(4)))
	mustSubmit(t, e, wl("a1", "a", 9, 1, gpus(2)), wl("b1", "b", 0, 2, gpus(4)))
	ds := e.Schedule(at(2))
	if len(ds) == 0 || ds[0].Workload != "b1" {
		t.Errorf("got %+v, want b1 admitted first despite lower priority", ds)
	}
}

func checkFairShareDecisions(e *Engine, ds []Decision) error {
	preemptors := map[*entry]bool{}
	for _, d := range ds {
		if d.Kind == Preempt && d.Reason == FairShare {
			preemptors[e.workloads[d.Workload].preemptor] = true
		}
	}
	for p := range preemptors {
		q := e.queues[p.w.Queue]
		after := map[*queue]Vector{}
		for _, v := range p.victims {
			vq := e.queues[v.w.Queue]
			if _, ok := after[vq]; !ok {
				after[vq] = vq.usage
			}
			after[vq] = after[vq].Sub(v.w.Request)
		}
		want := e.dominantShare(q, q.usage.Add(p.w.Request))
		for vq, usage := range after {
			if vq == q {
				continue
			}
			if got := e.dominantShare(vq, usage); got < want {
				return fmt.Errorf("victim queue %q share %v below preemptor queue %q share %v", vq.spec.Name, got, q.spec.Name, want)
			}
		}
	}
	return nil
}

func TestFairSharePreemptionKeepsVictimShareAbovePreemptor(t *testing.T) {
	for seed := range uint64(20) {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Parallel()
			f := &fuzzer{t: t, e: New(Config{}), rng: rand.New(rand.NewPCG(seed, 2))}
			for i, w := range []int64{1, 2, 3} {
				q := fairQueue(fmt.Sprintf("q%d", i), Vector{8000, 32 << 30, 4}, w)
				mustUpsert(t, f.e, q)
				f.queues = append(f.queues, q.Name)
			}
			fairShareSeen := 0
			for op := range 5000 {
				if f.rng.IntN(3) > 0 {
					f.step()
					continue
				}
				f.now++
				ds := f.e.Schedule(at(f.now))
				for _, d := range ds {
					if d.Reason == FairShare {
						fairShareSeen++
					}
				}
				if err := checkFairShareDecisions(f.e, ds); err != nil {
					t.Fatalf("op %d: %v", op, err)
				}
			}
			if fairShareSeen == 0 {
				t.Errorf("got no fair-share preemptions, want the scenario to exercise them")
			}
		})
	}
}
