package sim

import (
	"encoding/json"
	"fmt"
	"io"
	"time"

	"kueuelite/engine"
)

type Config struct {
	Queue              string
	StrictFIFO         bool
	EvictionDelay      time.Duration
	CheckpointInterval time.Duration
	ClusterQueues      []engine.ClusterQueue
}

type configJSON struct {
	Queue              string      `json:"queue"`
	StrictFIFO         bool        `json:"strictFIFO"`
	EvictionDelay      string      `json:"evictionDelay"`
	CheckpointInterval string      `json:"checkpointInterval"`
	ClusterQueues      []queueJSON `json:"clusterQueues"`
}

type queueJSON struct {
	Name           string         `json:"name"`
	Cohort         string         `json:"cohort"`
	Weight         int64          `json:"weight"`
	Nominal        quantities     `json:"nominal"`
	BorrowingLimit *quantities    `json:"borrowingLimit"`
	Preemption     preemptionJSON `json:"preemption"`
}

type quantities struct {
	CPUMilli    int64 `json:"cpuMilli"`
	MemoryBytes int64 `json:"memoryBytes"`
	GPU         int64 `json:"gpu"`
}

type preemptionJSON struct {
	WithinQueue         string `json:"withinQueue"`
	ReclaimWithinCohort string `json:"reclaimWithinCohort"`
	FairShare           bool   `json:"fairShare"`
}

func ParseConfig(r io.Reader) (Config, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var raw configJSON
	if err := dec.Decode(&raw); err != nil {
		return Config{}, fmt.Errorf("decode sim config: %w", err)
	}
	cfg := Config{Queue: raw.Queue, StrictFIFO: raw.StrictFIFO}
	var err error
	if cfg.EvictionDelay, err = optionalDuration(raw.EvictionDelay); err != nil {
		return Config{}, fmt.Errorf("evictionDelay: %w", err)
	}
	if cfg.CheckpointInterval, err = optionalDuration(raw.CheckpointInterval); err != nil {
		return Config{}, fmt.Errorf("checkpointInterval: %w", err)
	}
	for _, q := range raw.ClusterQueues {
		cq, err := q.toEngine()
		if err != nil {
			return Config{}, fmt.Errorf("cluster queue %q: %w", q.Name, err)
		}
		cfg.ClusterQueues = append(cfg.ClusterQueues, cq)
	}
	return cfg, nil
}

func optionalDuration(s string) (time.Duration, error) {
	if s == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, err
	}
	if d < 0 {
		return 0, fmt.Errorf("negative duration %s", s)
	}
	return d, nil
}

func (q queueJSON) toEngine() (engine.ClusterQueue, error) {
	cq := engine.ClusterQueue{
		Name:           q.Name,
		Cohort:         q.Cohort,
		Weight:         max(q.Weight, 1),
		Nominal:        q.Nominal.vector(),
		BorrowingLimit: engine.UnlimitedVector(),
	}
	if q.BorrowingLimit != nil {
		cq.BorrowingLimit = q.BorrowingLimit.vector()
	}
	switch q.Preemption.WithinQueue {
	case "", "Never":
	case "LowerPriority":
		cq.Preemption.WithinQueue = engine.WithinQueueLowerPriority
	default:
		return cq, fmt.Errorf("unknown withinQueue policy %q", q.Preemption.WithinQueue)
	}
	switch q.Preemption.ReclaimWithinCohort {
	case "", "Never":
	case "Any":
		cq.Preemption.ReclaimWithinCohort = engine.ReclaimAny
	default:
		return cq, fmt.Errorf("unknown reclaimWithinCohort policy %q", q.Preemption.ReclaimWithinCohort)
	}
	cq.Preemption.FairShare = q.Preemption.FairShare
	return cq, nil
}

func (q quantities) vector() engine.Vector {
	return engine.Vector{q.CPUMilli, q.MemoryBytes, q.GPU}
}
