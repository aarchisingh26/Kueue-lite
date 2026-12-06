package engine

import (
	"errors"
	"testing"
)

func TestOrdering(t *testing.T) {
	tests := []struct {
		name string
		ws   []Workload
		want []WorkloadID
	}{
		{
			name: "priority first",
			ws:   []Workload{wl("low", "q", 0, 0, gpus(1)), wl("high", "q", 5, 10, gpus(1))},
			want: []WorkloadID{"high", "low"},
		},
		{
			name: "then creation time",
			ws:   []Workload{wl("late", "q", 0, 10, gpus(1)), wl("early", "q", 0, 5, gpus(1))},
			want: []WorkloadID{"early", "late"},
		},
		{
			name: "then ID",
			ws:   []Workload{wl("b", "q", 0, 0, gpus(1)), wl("a", "q", 0, 0, gpus(1))},
			want: []WorkloadID{"a", "b"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := New(Config{})
			mustUpsert(t, e, standalone("q", gpus(1)))
			mustSubmit(t, e, tc.ws...)
			var got []WorkloadID
			for range tc.ws {
				ids := admitted(drain(e, at(100)))
				got = append(got, ids...)
				for _, id := range ids {
					if err := e.Finish(id); err != nil {
						t.Fatal(err)
					}
				}
			}
			wantIDs(t, got, tc.want...)
		})
	}
}

func TestFit(t *testing.T) {
	tests := []struct {
		name string
		req  Vector
		want []WorkloadID
	}{
		{"fits exactly", Vector{4000, 1 << 30, 4}, []WorkloadID{"w"}},
		{"cpu over by one", Vector{4001, 1 << 30, 4}, nil},
		{"memory over by one", Vector{4000, 1<<30 + 1, 4}, nil},
		{"gpu over by one", Vector{4000, 1 << 30, 5}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := New(Config{})
			mustUpsert(t, e, standalone("q", Vector{4000, 1 << 30, 4}))
			mustSubmit(t, e, wl("w", "q", 0, 0, tc.req))
			wantIDs(t, admitted(drain(e, at(0))), tc.want...)
		})
	}
}

func TestParkedUnparkOnFinish(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, standalone("q", gpus(4)))
	mustSubmit(t, e, wl("a", "q", 0, 0, gpus(3)), wl("b", "q", 0, 1, gpus(2)))
	wantIDs(t, admitted(drain(e, at(0))), "a")
	if got := phaseOf(e, "b"); got != phaseParked {
		t.Fatalf("got phase %d, want parked", got)
	}
	if err := e.Finish("a"); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(e, "b"); got != phasePending {
		t.Fatalf("got phase %d, want pending", got)
	}
	wantIDs(t, admitted(drain(e, at(1))), "b")
}

func TestBestEffortFIFOSkipsParkedHead(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, standalone("q", gpus(4)))
	mustSubmit(t, e,
		wl("running", "q", 0, 0, gpus(2)),
	)
	wantIDs(t, admitted(drain(e, at(0))), "running")
	mustSubmit(t, e, wl("big", "q", 0, 1, gpus(4)), wl("small", "q", 0, 2, gpus(2)))
	wantIDs(t, admitted(drain(e, at(2))), "small")
	if got := phaseOf(e, "big"); got != phaseParked {
		t.Errorf("got phase %d, want parked", got)
	}
}

func TestStrictFIFOBlocksBehindHead(t *testing.T) {
	e := New(Config{StrictFIFO: true})
	mustUpsert(t, e, standalone("q", gpus(4)))
	mustSubmit(t, e, wl("running", "q", 0, 0, gpus(2)))
	wantIDs(t, admitted(drain(e, at(0))), "running")
	mustSubmit(t, e, wl("big", "q", 0, 1, gpus(4)), wl("small", "q", 0, 2, gpus(2)))
	wantIDs(t, admitted(drain(e, at(2))))
	if err := e.Finish("running"); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, admitted(drain(e, at(3))), "big")
}

func TestErrors(t *testing.T) {
	e := New(Config{})
	mustUpsert(t, e, standalone("q", gpus(4)))
	mustSubmit(t, e, wl("a", "q", 0, 0, gpus(1)))
	tests := []struct {
		name string
		err  error
		want error
	}{
		{"submit to unknown queue", e.Submit(wl("x", "nope", 0, 0, gpus(1))), ErrUnknownQueue},
		{"duplicate submit", e.Submit(wl("a", "q", 0, 0, gpus(1))), ErrDuplicateWorkload},
		{"finish unknown", e.Finish("ghost"), ErrUnknownWorkload},
		{"release pending", e.Release("a"), ErrNotEvicting},
		{"delete unknown queue", e.DeleteQueue("nope"), ErrUnknownQueue},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if !errors.Is(tc.err, tc.want) {
				t.Errorf("got %v, want %v", tc.err, tc.want)
			}
		})
	}
}

func TestUpsertValidation(t *testing.T) {
	e := New(Config{})
	bad := []ClusterQueue{
		{Name: "", Weight: 1},
		{Name: "zero-weight"},
		{Name: "negative", Weight: 1, Nominal: Vector{-1, 0, 0}},
	}
	for _, q := range bad {
		if err := e.UpsertQueue(q); err == nil {
			t.Errorf("upsert %+v: got nil error, want error", q)
		}
	}
}
