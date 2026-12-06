package engine

import (
	"container/heap"
	"slices"
	"time"
)

func (e *Engine) Schedule(now time.Time) []Decision {
	for {
		decisions, parked := e.round(now)
		if len(decisions) > 0 || !parked {
			return decisions
		}
	}
}

func (e *Engine) round(now time.Time) ([]Decision, bool) {
	var decisions []Decision
	parked := false
	for _, h := range e.heads() {
		q := e.queues[h.w.Queue]
		if ok, borrowing := e.fit(q, h); ok {
			e.admit(q, h, now)
			decisions = append(decisions, Decision{Kind: Admit, Workload: h.w.ID, Borrowing: borrowing})
			continue
		}
		if len(h.victims) > 0 {
			continue
		}
		if vs := e.findVictims(h); len(vs) > 0 {
			decisions = append(decisions, e.evict(h, vs)...)
			continue
		}
		if e.cfg.StrictFIFO {
			continue
		}
		delete(e.nominated, h.w.ID)
		q.park(h)
		parked = true
	}
	return decisions, parked
}

type head struct {
	e         *entry
	share     float64
	nominated bool
}

func (e *Engine) heads() []*entry {
	var hs []head
	for _, q := range e.queues {
		h := q.head()
		if q.deleted || h == nil {
			continue
		}
		_, nominated := e.nominated[h.w.ID]
		hs = append(hs, head{e: h, share: e.headShare(q), nominated: nominated})
	}
	slices.SortFunc(hs, func(a, b head) int {
		switch {
		case a.nominated != b.nominated:
			if a.nominated {
				return -1
			}
			return 1
		case a.share < b.share:
			return -1
		case a.share > b.share:
			return 1
		case before(a.e, b.e):
			return -1
		}
		return 1
	})
	out := make([]*entry, len(hs))
	for i, h := range hs {
		out[i] = h.e
	}
	return out
}

func (e *Engine) admit(q *queue, en *entry, now time.Time) {
	heap.Remove(&q.pending, en.index)
	e.admitSeq++
	en.admitted = now
	en.admitSeq = e.admitSeq
	q.charge(en, phaseAdmitted)
	for _, v := range en.victims {
		v.preemptor = nil
	}
	en.victims = nil
	delete(e.nominated, en.w.ID)
}
