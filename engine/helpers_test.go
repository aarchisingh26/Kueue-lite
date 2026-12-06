package engine

import (
	"reflect"
	"testing"
	"time"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func gpus(n int64) Vector { return Vector{0, 0, n} }

func at(sec int) time.Time { return epoch.Add(time.Duration(sec) * time.Second) }

func standalone(name string, nominal Vector) ClusterQueue {
	return ClusterQueue{Name: name, Nominal: nominal, Weight: 1}
}

func mustUpsert(t *testing.T, e *Engine, qs ...ClusterQueue) {
	t.Helper()
	for _, q := range qs {
		if err := e.UpsertQueue(q); err != nil {
			t.Fatalf("upsert %q: %v", q.Name, err)
		}
	}
}

func mustSubmit(t *testing.T, e *Engine, ws ...Workload) {
	t.Helper()
	for _, w := range ws {
		if err := e.Submit(w); err != nil {
			t.Fatalf("submit %q: %v", w.ID, err)
		}
	}
}

func wl(id, queue string, prio int32, created int, req Vector) Workload {
	return Workload{ID: WorkloadID(id), Queue: queue, Priority: prio, Created: at(created), Request: req}
}

func drain(e *Engine, now time.Time) []Decision {
	var all []Decision
	for {
		ds := e.Schedule(now)
		if len(ds) == 0 {
			return all
		}
		all = append(all, ds...)
	}
}

func admitted(ds []Decision) []WorkloadID {
	var ids []WorkloadID
	for _, d := range ds {
		if d.Kind == Admit {
			ids = append(ids, d.Workload)
		}
	}
	return ids
}

func wantIDs(t *testing.T, got []WorkloadID, want ...WorkloadID) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func phaseOf(e *Engine, id WorkloadID) phase {
	en, ok := e.workloads[id]
	if !ok {
		return -1
	}
	return en.phase
}
