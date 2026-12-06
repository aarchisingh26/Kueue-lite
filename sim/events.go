package sim

import (
	"container/heap"
	"time"
)

type eventKind int

const (
	arrival eventKind = iota
	completion
	evictionDone
	nodeAdded
	scaleTick
)

type event struct {
	at   time.Time
	seq  uint64
	kind eventKind
	job  int
	gen  int
}

type eventHeap []event

func (h eventHeap) Len() int { return len(h) }

func (h eventHeap) Less(i, j int) bool {
	if !h[i].at.Equal(h[j].at) {
		return h[i].at.Before(h[j].at)
	}
	return h[i].seq < h[j].seq
}

func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *eventHeap) Push(x any) { *h = append(*h, x.(event)) }

func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	ev := old[n-1]
	*h = old[:n-1]
	return ev
}

type clock struct {
	events eventHeap
	seq    uint64
	now    time.Time
}

func (c *clock) schedule(at time.Time, kind eventKind, job, gen int) {
	c.seq++
	heap.Push(&c.events, event{at: at, seq: c.seq, kind: kind, job: job, gen: gen})
}

func (c *clock) next() (event, bool) {
	if len(c.events) == 0 {
		return event{}, false
	}
	ev := heap.Pop(&c.events).(event)
	c.now = ev.at
	return ev, true
}
