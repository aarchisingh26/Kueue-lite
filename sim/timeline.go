package sim

import (
	"time"

	"kueuelite/engine"
)

type Point struct {
	At   time.Duration
	GPUs int64
}

type Timeline struct {
	Makespan    time.Duration
	Capacity    []Point
	Usage       map[string][]Point
	Preemptions []time.Duration
	Waits       []time.Duration
}

func (s *Sim) Timeline() Timeline {
	tl := Timeline{Usage: map[string][]Point{}}
	for _, js := range s.jobs {
		if js.done {
			tl.Makespan = max(tl.Makespan, js.finished.Sub(start))
			tl.Waits = append(tl.Waits, js.wait)
		}
	}
	for _, st := range s.util.capacity {
		tl.Capacity = append(tl.Capacity, Point{At: st.at.Sub(start), GPUs: st.value[engine.GPU]})
	}
	for team, sts := range s.util.gpu {
		for _, st := range sts {
			tl.Usage[team] = append(tl.Usage[team], Point{At: st.at.Sub(start), GPUs: st.value})
		}
	}
	tl.Preemptions = append(tl.Preemptions, s.preemptedAt...)
	return tl
}
