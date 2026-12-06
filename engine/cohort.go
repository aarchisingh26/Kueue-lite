package engine

func (e *Engine) members(spec ClusterQueue) []*queue {
	if spec.Cohort == "" {
		if q, ok := e.queues[spec.Name]; ok {
			return []*queue{q}
		}
		return nil
	}
	var ms []*queue
	for _, q := range e.queues {
		if q.spec.Cohort == spec.Cohort {
			ms = append(ms, q)
		}
	}
	return ms
}

func (e *Engine) unparkCohort(spec ClusterQueue) {
	for _, m := range e.members(spec) {
		m.unparkAll()
	}
}

func (e *Engine) cohortUsage(q *queue) (usage, capacity Vector) {
	for _, m := range e.members(q.spec) {
		usage = usage.Add(m.usage)
		if !m.deleted {
			capacity = capacity.Add(m.spec.Nominal)
		}
	}
	return usage, capacity
}

func (e *Engine) fit(q *queue, req Vector) (fits, borrowing bool) {
	after := q.usage.Add(req)
	if !after.LessEq(q.spec.Nominal.Add(q.spec.BorrowingLimit)) {
		return false, false
	}
	usage, capacity := e.cohortUsage(q)
	if !usage.Add(req).LessEq(capacity) {
		return false, false
	}
	return true, !after.LessEq(q.spec.Nominal)
}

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

func (e *Engine) fairShareAllows(w *entry, q *queue, c victim) bool {
	return false
}

func (e *Engine) headShare(q *queue) float64 {
	return 0
}
