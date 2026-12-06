package engine

import "testing"

func cohortQueue(name string, nominal, limit Vector) ClusterQueue {
	return ClusterQueue{Name: name, Cohort: "research", Nominal: nominal, BorrowingLimit: limit, Weight: 1}
}

func TestBorrowUpToLimit(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, cohortQueue("a", gpus(4), gpus(2)), cohortQueue("b", gpus(8), gpus(0)))
	mustSubmit(t, e,
		wl("own", "a", 0, 0, gpus(4)),
		wl("borrow", "a", 0, 1, gpus(2)),
		wl("over", "a", 0, 2, gpus(1)),
	)
	ds := drain(e, at(0))
	want := []Decision{
		{Kind: Admit, Workload: "own"},
		{Kind: Admit, Workload: "borrow", Borrowing: true},
	}
	if len(ds) != len(want) {
		t.Fatalf("got %v, want %v", ds, want)
	}
	for i := range want {
		if ds[i] != want[i] {
			t.Errorf("decision %d: got %+v, want %+v", i, ds[i], want[i])
		}
	}
	if got := phaseOf(e, "over"); got != phaseParked {
		t.Errorf("got phase %d, want parked", got)
	}
}

func TestStandaloneQueueCannotBorrow(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e,
		ClusterQueue{Name: "solo", Nominal: gpus(4), BorrowingLimit: UnlimitedVector(), Weight: 1},
		ClusterQueue{Name: "other", Nominal: gpus(8), Weight: 1},
	)
	mustSubmit(t, e, wl("w", "solo", 0, 0, gpus(5)))
	wantIDs(t, admitted(drain(e, at(0))))
}

func TestCohortCapHoldsWhenAllBorrow(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e,
		cohortQueue("a", gpus(4), UnlimitedVector()),
		cohortQueue("b", gpus(4), UnlimitedVector()),
		cohortQueue("c", gpus(4), UnlimitedVector()),
	)
	mustSubmit(t, e,
		wl("a1", "a", 0, 0, gpus(5)),
		wl("b1", "b", 0, 1, gpus(5)),
		wl("c1", "c", 0, 2, gpus(5)),
	)
	wantIDs(t, admitted(drain(e, at(0))), "a1", "b1")
	usage, capacity := e.cohortUsage(e.queues["a"])
	if usage[GPU] != 10 || capacity[GPU] != 12 {
		t.Errorf("got usage %d capacity %d, want 10 and 12", usage[GPU], capacity[GPU])
	}
	if got := phaseOf(e, "c1"); got != phaseParked {
		t.Errorf("got phase %d, want parked", got)
	}
}

func TestDeleteQueueShrinksCohort(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e,
		cohortQueue("a", gpus(4), UnlimitedVector()),
		cohortQueue("b", gpus(4), UnlimitedVector()),
	)
	mustSubmit(t, e, wl("b1", "b", 0, 0, gpus(2)), wl("a1", "a", 0, 1, gpus(4)))
	wantIDs(t, admitted(drain(e, at(0))), "b1", "a1")
	if err := e.DeleteQueue("b"); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(e, "b1"); got != phaseAdmitted {
		t.Errorf("got phase %d, want admitted", got)
	}
	usage, capacity := e.cohortUsage(e.queues["a"])
	if usage[GPU] != 6 || capacity[GPU] != 4 {
		t.Errorf("got usage %d capacity %d, want 6 and 4", usage[GPU], capacity[GPU])
	}
	mustSubmit(t, e, wl("a2", "a", 0, 2, gpus(1)))
	wantIDs(t, admitted(drain(e, at(2))))
	for _, id := range []WorkloadID{"b1", "a1"} {
		if err := e.Finish(id); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := e.queues["b"]; ok {
		t.Errorf("got deleted queue still present after its last workload finished, want it gone")
	}
	wantIDs(t, admitted(drain(e, at(3))), "a2")
}

func TestUnparkScopedToCohort(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e,
		cohortQueue("a", gpus(2), UnlimitedVector()),
		cohortQueue("b", gpus(2), UnlimitedVector()),
		standalone("solo", gpus(2)),
	)
	mustSubmit(t, e,
		wl("a1", "a", 0, 0, gpus(4)),
		wl("b1", "b", 0, 1, gpus(1)),
		wl("s1", "solo", 0, 2, gpus(2)),
		wl("s2", "solo", 0, 3, gpus(1)),
	)
	wantIDs(t, admitted(drain(e, at(0))), "a1", "s1")
	if err := e.Finish("s1"); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(e, "b1"); got != phaseParked {
		t.Errorf("got b1 phase %d, want parked after a finish in another cohort", got)
	}
	if got := phaseOf(e, "s2"); got != phasePending {
		t.Errorf("got s2 phase %d, want pending", got)
	}
	if err := e.Finish("a1"); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(e, "b1"); got != phasePending {
		t.Errorf("got b1 phase %d, want pending", got)
	}
}
