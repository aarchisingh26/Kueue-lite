package engine

func (e *Engine) dominantShare(q *queue, usage Vector) float64 {
	_, capacity := e.cohortUsage(q)
	b := q.borrowed(usage)
	share := 0.0
	for r := range b {
		if capacity[r] > 0 {
			share = max(share, float64(b[r])/float64(capacity[r])/float64(q.spec.Weight))
		}
	}
	return share
}

func (e *Engine) fairShareEnabled(q *queue) bool {
	for _, m := range e.members(q.spec) {
		if m.spec.Preemption.FairShare {
			return true
		}
	}
	return false
}

func (e *Engine) headShare(q *queue) float64 {
	if !e.fairShareEnabled(q) {
		return 0
	}
	return e.dominantShare(q, q.usage)
}

func (e *Engine) fairShareAllows(w *entry, q *queue, c victim) bool {
	victimShare := e.dominantShare(c.q, c.q.usage.Sub(c.e.w.Request))
	return victimShare >= e.dominantShare(q, q.usage.Add(w.w.Request))
}
