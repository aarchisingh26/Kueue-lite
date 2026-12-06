package engine

func (e *Engine) members(spec ClusterQueue) []*queue {
	q, ok := e.queues[spec.Name]
	if !ok {
		return nil
	}
	return []*queue{q}
}

func (e *Engine) unparkCohort(spec ClusterQueue) {
	for _, m := range e.members(spec) {
		m.unparkAll()
	}
}

func (e *Engine) fit(q *queue, req Vector) (fits, borrowing bool) {
	after := q.usage.Add(req)
	return after.LessEq(q.spec.Nominal), false
}

func (e *Engine) dominantShare(q *queue, usage Vector) float64 {
	return 0
}
