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

func sameCohort(a, b *queue) bool {
	return a == b || (a.spec.Cohort != "" && a.spec.Cohort == b.spec.Cohort)
}

func (e *Engine) reservations(q *queue, self *entry) (inQueue, inCohort Vector) {
	for _, n := range e.nominated {
		nq := e.queues[n.w.Queue]
		if n == self || !sameCohort(q, nq) {
			continue
		}
		inCohort = inCohort.Add(n.w.Request)
		if nq == q {
			inQueue = inQueue.Add(n.w.Request)
		}
	}
	return inQueue, inCohort
}

func (e *Engine) fit(q *queue, w *entry) (fits, borrowing bool) {
	resQueue, resCohort := e.reservations(q, w)
	after := q.usage.Add(w.w.Request)
	if !after.Add(resQueue).LessEq(q.spec.Nominal.Add(q.spec.BorrowingLimit)) {
		return false, false
	}
	usage, capacity := e.cohortUsage(q)
	if !usage.Add(resCohort).Add(w.w.Request).LessEq(capacity) {
		return false, false
	}
	return true, !after.LessEq(q.spec.Nominal)
}
