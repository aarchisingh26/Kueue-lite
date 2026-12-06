package engine

import (
	"container/heap"
	"time"
)

type phase int

const (
	phasePending phase = iota
	phaseParked
	phaseAdmitted
	phaseEvicting
)

type entry struct {
	w         Workload
	phase     phase
	index     int
	admitted  time.Time
	admitSeq  uint64
	preemptor *entry
	victims   []*entry
}

func before(a, b *entry) bool {
	if a.w.Priority != b.w.Priority {
		return a.w.Priority > b.w.Priority
	}
	if !a.w.Created.Equal(b.w.Created) {
		return a.w.Created.Before(b.w.Created)
	}
	return a.w.ID < b.w.ID
}

type pendingHeap []*entry

func (h pendingHeap) Len() int           { return len(h) }
func (h pendingHeap) Less(i, j int) bool { return before(h[i], h[j]) }

func (h pendingHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *pendingHeap) Push(x any) {
	e := x.(*entry)
	e.index = len(*h)
	*h = append(*h, e)
}

func (h *pendingHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*h = old[:n-1]
	return e
}

type queue struct {
	spec    ClusterQueue
	deleted bool
	pending pendingHeap
	parked  map[WorkloadID]*entry
	running map[WorkloadID]*entry
	usage   Vector
}

func newQueue(spec ClusterQueue) *queue {
	return &queue{
		spec:    spec,
		parked:  map[WorkloadID]*entry{},
		running: map[WorkloadID]*entry{},
	}
}

func (q *queue) head() *entry {
	if len(q.pending) == 0 {
		return nil
	}
	return q.pending[0]
}

func (q *queue) enqueue(e *entry) {
	e.phase = phasePending
	heap.Push(&q.pending, e)
}

func (q *queue) park(e *entry) {
	heap.Remove(&q.pending, e.index)
	e.phase = phaseParked
	q.parked[e.w.ID] = e
}

func (q *queue) unparkAll() {
	for id, e := range q.parked {
		delete(q.parked, id)
		q.enqueue(e)
	}
}

func (q *queue) charge(e *entry, p phase) {
	e.phase = p
	q.running[e.w.ID] = e
	q.usage = q.usage.Add(e.w.Request)
}

func (q *queue) uncharge(e *entry) {
	delete(q.running, e.w.ID)
	q.usage = q.usage.Sub(e.w.Request)
}

func (q *queue) remove(e *entry) {
	switch e.phase {
	case phasePending:
		heap.Remove(&q.pending, e.index)
	case phaseParked:
		delete(q.parked, e.w.ID)
	default:
		q.uncharge(e)
	}
}

func (q *queue) borrowed(usage Vector) Vector {
	var b Vector
	for r := range b {
		b[r] = max(0, usage[r]-q.spec.Nominal[r])
	}
	return b
}

func (q *queue) empty() bool {
	return len(q.pending) == 0 && len(q.parked) == 0 && len(q.running) == 0
}
