package engine

import (
	"reflect"
	"testing"
)

func lowerPriority(name string, nominal Vector) ClusterQueue {
	q := standalone(name, nominal)
	q.Preemption.WithinQueue = WithinQueueLowerPriority
	return q
}

func reclaiming(name string, nominal Vector) ClusterQueue {
	q := cohortQueue(name, nominal, UnlimitedVector())
	q.Preemption.ReclaimWithinCohort = ReclaimAny
	return q
}

func preempted(ds []Decision) []WorkloadID {
	var ids []WorkloadID
	for _, d := range ds {
		if d.Kind == Preempt {
			ids = append(ids, d.Workload)
		}
	}
	return ids
}

func admitAll(t *testing.T, e *Engine, now int, ws ...Workload) {
	t.Helper()
	for _, w := range ws {
		mustSubmit(t, e, w)
		if got := admitted(drain(e, at(now))); !reflect.DeepEqual(got, []WorkloadID{w.ID}) {
			t.Fatalf("admitting %q: got %v", w.ID, got)
		}
	}
}

func TestWithinQueueVictimChoice(t *testing.T) {
	tests := []struct {
		name    string
		running []Workload
		want    []WorkloadID
	}{
		{
			name:    "lower priority chosen over equal",
			running: []Workload{wl("low", "q", 1, 0, gpus(2)), wl("equal", "q", 5, 1, gpus(2))},
			want:    []WorkloadID{"low"},
		},
		{
			name:    "lowest priority first",
			running: []Workload{wl("p1", "q", 1, 0, gpus(2)), wl("p3", "q", 3, 1, gpus(2))},
			want:    []WorkloadID{"p1"},
		},
		{
			name:    "equal priority is never a victim",
			running: []Workload{wl("e1", "q", 5, 0, gpus(2)), wl("e2", "q", 5, 1, gpus(2))},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := New(Config{})
			mustUpsert(t, e, lowerPriority("q", gpus(4)))
			admitAll(t, e, 0, tc.running...)
			mustSubmit(t, e, wl("hi", "q", 5, 10, gpus(2)))
			ds := drain(e, at(10))
			wantIDs(t, preempted(ds), tc.want...)
			for _, d := range ds {
				if d.Kind == Preempt && d.Reason != WithinQueue {
					t.Errorf("got reason %v, want WithinQueue", d.Reason)
				}
			}
		})
	}
}

func TestReclaimTargetsOnlyBorrowingQueues(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, reclaiming("a", gpus(4)), reclaiming("b", gpus(4)), reclaiming("c", gpus(4)))
	admitAll(t, e, 0,
		wl("b1", "b", 0, 0, gpus(4)),
		wl("c1", "c", 0, 1, gpus(4)),
		wl("c2", "c", 0, 2, gpus(2)),
	)
	mustSubmit(t, e, wl("a1", "a", 0, 3, gpus(4)))
	ds := drain(e, at(3))
	wantIDs(t, preempted(ds), "c2")
	if len(ds) != 1 || ds[0].Reason != Reclaim {
		t.Errorf("got %+v, want one Reclaim preemption", ds)
	}
}

func TestReclaimNeverLetsPreemptorBorrow(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, reclaiming("a", gpus(4)), reclaiming("b", gpus(4)))
	admitAll(t, e, 0, wl("b1", "b", 0, 0, gpus(4)), wl("b2", "b", 0, 1, gpus(4)))
	mustSubmit(t, e, wl("a1", "a", 0, 2, gpus(6)))
	wantIDs(t, preempted(drain(e, at(2))))
	if got := phaseOf(e, "a1"); got != phaseParked {
		t.Errorf("got phase %d, want parked", got)
	}
}

func TestMinimizationDropsUnneededVictim(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, lowerPriority("q", gpus(4)))
	admitAll(t, e, 0, wl("big", "q", 1, 0, gpus(3)), wl("small", "q", 0, 1, gpus(1)))
	mustSubmit(t, e, wl("hi", "q", 9, 2, gpus(3)))
	wantIDs(t, preempted(drain(e, at(2))), "big")
	if got := phaseOf(e, "small"); got != phaseAdmitted {
		t.Errorf("got phase %d, want admitted", got)
	}
}

func TestNominatedDoesNotPreemptTwice(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, lowerPriority("q", gpus(4)))
	admitAll(t, e, 0, wl("l1", "q", 0, 0, gpus(2)), wl("l2", "q", 0, 1, gpus(2)))
	mustSubmit(t, e, wl("hi", "q", 9, 2, gpus(2)))
	wantIDs(t, preempted(drain(e, at(2))), "l2")
	for now := 3; now < 6; now++ {
		if ds := drain(e, at(now)); len(ds) != 0 {
			t.Fatalf("cycle at %d: got %+v, want no decisions while the victim evicts", now, ds)
		}
	}
	if err := e.Release("l2"); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, admitted(drain(e, at(6))), "hi")
}

func TestReleasedKeepsFIFOPosition(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, lowerPriority("q", gpus(4)))
	admitAll(t, e, 0, wl("first", "q", 0, 0, gpus(4)))
	mustSubmit(t, e, wl("second", "q", 0, 5, gpus(4)))
	drain(e, at(5))
	mustSubmit(t, e, wl("hi", "q", 9, 10, gpus(4)))
	wantIDs(t, preempted(drain(e, at(10))), "first")
	if err := e.Release("first"); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, admitted(drain(e, at(11))), "hi")
	if err := e.Finish("hi"); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, admitted(drain(e, at(12))), "first")
}

func TestEvictingUsageHeldUntilRelease(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, lowerPriority("q", gpus(4)))
	admitAll(t, e, 0, wl("low", "q", 0, 0, gpus(4)))
	mustSubmit(t, e, wl("hi", "q", 9, 1, gpus(4)))
	drain(e, at(1))
	if got := e.queues["q"].usage[GPU]; got != 4 {
		t.Errorf("got usage %d while evicting, want 4", got)
	}
	if err := e.Finish("hi"); err != nil {
		t.Fatal(err)
	}
	if got := e.workloads["low"].preemptor; got != nil {
		t.Errorf("got preemptor %q after it finished, want nil", got.w.ID)
	}
}

func TestRestoreChargesUsage(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, standalone("q", gpus(4)))
	if err := e.Restore(wl("r", "q", 0, 0, gpus(3))); err != nil {
		t.Fatal(err)
	}
	mustSubmit(t, e, wl("w", "q", 0, 1, gpus(2)))
	wantIDs(t, admitted(drain(e, at(1))))
	if err := e.Finish("r"); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, admitted(drain(e, at(2))), "w")
}

func TestRestoreEvictingHoldsUsageUntilRelease(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, standalone("q", gpus(4)))
	if err := e.RestoreEvicting(wl("terminating", "q", 0, 0, gpus(4))); err != nil {
		t.Fatal(err)
	}
	mustSubmit(t, e, wl("next", "q", 0, 1, gpus(4)))
	wantIDs(t, admitted(drain(e, at(1))))
	if err := e.Release("terminating"); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(e, "terminating"); got != phasePending {
		t.Errorf("got phase %d after release, want pending", got)
	}
	wantIDs(t, admitted(drain(e, at(2))), "terminating")
}
