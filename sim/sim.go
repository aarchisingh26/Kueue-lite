package sim

import (
	"errors"
	"fmt"
	"time"

	"kueuelite/engine"
)

var start = time.Unix(0, 0).UTC()

type jobState struct {
	job          Job
	request      engine.Vector
	gen          int
	admitted     time.Time
	pendingSince time.Time
	progress     time.Duration
	wait         time.Duration
	lost         time.Duration
	preemptions  int
	done         bool
	finished     time.Time
}

type Sim struct {
	cfg   Config
	eng   *engine.Engine
	clk   clock
	jobs  []jobState
	index map[engine.WorkloadID]int
	util  utilization
}

func New(cfg Config, jobs []Job) (*Sim, error) {
	s := &Sim{
		cfg:   cfg,
		eng:   engine.New(engine.Config{StrictFIFO: cfg.StrictFIFO}),
		clk:   clock{now: start},
		jobs:  make([]jobState, len(jobs)),
		index: make(map[engine.WorkloadID]int, len(jobs)),
		util:  newUtilization(start),
	}
	for _, cq := range cfg.ClusterQueues {
		if err := s.eng.UpsertQueue(cq); err != nil {
			return nil, err
		}
		s.util.capacity = s.util.capacity.Add(cq.Nominal)
	}
	for i, j := range jobs {
		if _, dup := s.index[j.ID]; dup {
			return nil, fmt.Errorf("job %q: %w", j.ID, engine.ErrDuplicateWorkload)
		}
		s.index[j.ID] = i
		s.jobs[i] = jobState{job: j, request: j.Request()}
		s.clk.schedule(start.Add(j.Submit), arrival, i, 0)
	}
	return s, nil
}

func Run(cfg Config, jobs []Job) (Report, error) {
	s, err := New(cfg, jobs)
	if err != nil {
		return Report{}, err
	}
	if err := s.Run(); err != nil {
		return Report{}, err
	}
	return s.Report(), nil
}

func (s *Sim) Run() error {
	for {
		ev, ok := s.clk.next()
		if !ok {
			return nil
		}
		s.util.advance(s.clk.now)
		if err := s.handle(ev); err != nil {
			return fmt.Errorf("event at %s: %w", ev.at.Sub(start), err)
		}
		if err := s.schedule(); err != nil {
			return err
		}
	}
}

func (s *Sim) handle(ev event) error {
	js := &s.jobs[ev.job]
	switch ev.kind {
	case arrival:
		js.pendingSince = s.clk.now
		return s.eng.Submit(s.workload(js))
	case completion:
		if ev.gen != js.gen {
			return nil
		}
		js.done = true
		js.finished = s.clk.now
		s.util.add(js.job.Queue, engine.Vector{}.Sub(js.request))
		return s.eng.Finish(js.job.ID)
	case evictionDone:
		js.pendingSince = s.clk.now
		s.util.add(js.job.Queue, engine.Vector{}.Sub(js.request))
		return s.eng.Release(js.job.ID)
	}
	return fmt.Errorf("unknown event kind %d", ev.kind)
}

func (s *Sim) workload(js *jobState) engine.Workload {
	queue := js.job.Queue
	if s.cfg.Queue != "" {
		queue = s.cfg.Queue
	}
	return engine.Workload{
		ID:       js.job.ID,
		Queue:    queue,
		Priority: js.job.Priority,
		Created:  start.Add(js.job.Submit),
		Request:  js.request,
	}
}

func (s *Sim) schedule() error {
	for {
		ds := s.eng.Schedule(s.clk.now)
		if len(ds) == 0 {
			return nil
		}
		for _, d := range ds {
			i, ok := s.index[d.Workload]
			if !ok {
				return errors.New("engine decided on unknown workload " + string(d.Workload))
			}
			if d.Kind == engine.Admit {
				s.admit(i)
				continue
			}
			s.preempt(i)
		}
	}
}

func (s *Sim) admit(i int) {
	js := &s.jobs[i]
	now := s.clk.now
	js.admitted = now
	js.wait += now.Sub(js.pendingSince)
	s.util.add(js.job.Queue, js.request)
	s.clk.schedule(now.Add(js.job.Duration-js.progress), completion, i, js.gen)
}

func (s *Sim) preempt(i int) {
	js := &s.jobs[i]
	now := s.clk.now
	elapsed := now.Sub(js.admitted)
	lost := elapsed
	if s.cfg.CheckpointInterval > 0 {
		lost = elapsed % s.cfg.CheckpointInterval
	}
	js.gen++
	js.progress += elapsed - lost
	js.lost += lost
	js.preemptions++
	s.clk.schedule(now.Add(s.cfg.EvictionDelay), evictionDone, i, js.gen)
}
