package engine

import (
	"cmp"
	"slices"
	"strings"
)

type victim struct {
	e      *entry
	q      *queue
	reason PreemptReason
}

func (e *Engine) findVictims(w *entry) []victim {
	q := e.queues[w.w.Queue]
	var removed []victim
	fits := false
	for _, c := range e.candidates(w, q) {
		c.reason = e.reason(w, q, c)
		if c.reason == NoReason {
			continue
		}
		c.q.usage = c.q.usage.Sub(c.e.w.Request)
		removed = append(removed, c)
		if e.victimsFit(w, q, removed) {
			fits = true
			break
		}
	}
	if fits {
		removed = e.minimize(w, q, removed)
	}
	for _, v := range removed {
		v.q.usage = v.q.usage.Add(v.e.w.Request)
	}
	if !fits {
		return nil
	}
	return removed
}

func (e *Engine) minimize(w *entry, q *queue, removed []victim) []victim {
	for i := len(removed) - 1; i >= 0; i-- {
		v := removed[i]
		v.q.usage = v.q.usage.Add(v.e.w.Request)
		rest := slices.Delete(slices.Clone(removed), i, i+1)
		if e.victimsFit(w, q, rest) {
			removed = rest
			continue
		}
		v.q.usage = v.q.usage.Sub(v.e.w.Request)
	}
	return removed
}

func (e *Engine) victimsFit(w *entry, q *queue, removed []victim) bool {
	fits, borrowing := e.fit(q, w)
	if !fits {
		return false
	}
	return !borrowing || !slices.ContainsFunc(removed, func(v victim) bool { return v.reason == Reclaim })
}

func (e *Engine) reason(w *entry, q *queue, c victim) PreemptReason {
	if c.q == q {
		return WithinQueue
	}
	if c.q.borrowed(c.q.usage).IsZero() {
		return NoReason
	}
	p := q.spec.Preemption
	if p.FairShare && e.fairShareAllows(w, q, c) {
		return FairShare
	}
	if p.ReclaimWithinCohort == ReclaimAny {
		return Reclaim
	}
	return NoReason
}

func (e *Engine) candidates(w *entry, q *queue) []victim {
	var cs []victim
	p := q.spec.Preemption
	if p.WithinQueue == WithinQueueLowerPriority {
		for _, en := range q.running {
			if en.phase == phaseAdmitted && en.w.Priority < w.w.Priority {
				cs = append(cs, victim{e: en, q: q})
			}
		}
	}
	shares := map[*queue]float64{}
	if p.ReclaimWithinCohort == ReclaimAny || p.FairShare {
		for _, m := range e.members(q.spec) {
			if m == q || m.borrowed(m.usage).IsZero() {
				continue
			}
			shares[m] = e.dominantShare(m, m.usage)
			for _, en := range m.running {
				if en.phase == phaseAdmitted {
					cs = append(cs, victim{e: en, q: m})
				}
			}
		}
	}
	slices.SortFunc(cs, func(a, b victim) int { return compareCandidates(q, shares, a, b) })
	return cs
}

func compareCandidates(q *queue, shares map[*queue]float64, a, b victim) int {
	if (a.q == q) != (b.q == q) {
		if a.q != q {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(shares[b.q], shares[a.q]); c != 0 {
		return c
	}
	if c := strings.Compare(a.q.spec.Name, b.q.spec.Name); c != 0 {
		return c
	}
	if c := cmp.Compare(a.e.w.Priority, b.e.w.Priority); c != 0 {
		return c
	}
	if c := cmp.Compare(b.e.admitSeq, a.e.admitSeq); c != 0 {
		return c
	}
	return strings.Compare(string(a.e.w.ID), string(b.e.w.ID))
}

func (e *Engine) evict(preemptor *entry, vs []victim) []Decision {
	e.nominated[preemptor.w.ID] = preemptor
	ds := make([]Decision, 0, len(vs))
	for _, v := range vs {
		v.e.phase = phaseEvicting
		v.e.preemptor = preemptor
		preemptor.victims = append(preemptor.victims, v.e)
		ds = append(ds, Decision{Kind: Preempt, Workload: v.e.w.ID, Reason: v.reason})
	}
	return ds
}
