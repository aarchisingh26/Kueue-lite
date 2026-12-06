package sim

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"kueuelite/engine"
)

type Config struct {
	Queue              string
	StrictFIFO         bool
	EvictionDelay      time.Duration
	CheckpointInterval time.Duration
	ClusterQueues      []engine.ClusterQueue
	Autoscaler         *Autoscaler
}

type Autoscaler struct {
	Predictive     bool
	Queue          string
	NodeShape      engine.Vector
	MinNodes       int
	MaxNodes       int
	ScaleUpDelay   time.Duration
	ScaleDownDelay time.Duration
	ProvisionDelay time.Duration
}

type autoscalerJSON struct {
	Mode           string     `json:"mode"`
	Queue          string     `json:"queue"`
	NodeShape      quantities `json:"nodeShape"`
	MinNodes       int        `json:"minNodes"`
	MaxNodes       int        `json:"maxNodes"`
	ScaleUpDelay   string     `json:"scaleUpDelay"`
	ScaleDownDelay string     `json:"scaleDownDelay"`
	ProvisionDelay string     `json:"provisionDelay"`
}

type configJSON struct {
	Queue              string          `json:"queue"`
	StrictFIFO         bool            `json:"strictFIFO"`
	EvictionDelay      string          `json:"evictionDelay"`
	CheckpointInterval string          `json:"checkpointInterval"`
	ClusterQueues      []queueJSON     `json:"clusterQueues"`
	Autoscaler         *autoscalerJSON `json:"autoscaler"`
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
	if raw.Autoscaler != nil {
		if cfg.Autoscaler, err = raw.Autoscaler.parse(cfg.ClusterQueues); err != nil {
			return Config{}, fmt.Errorf("autoscaler: %w", err)
		}
	}
	return cfg, nil
}

func (a autoscalerJSON) parse(queues []engine.ClusterQueue) (*Autoscaler, error) {
	out := &Autoscaler{Queue: a.Queue, NodeShape: a.NodeShape.vector(), MinNodes: a.MinNodes, MaxNodes: a.MaxNodes}
	switch a.Mode {
	case "reactive":
	case "predictive":
		out.Predictive = true
	default:
		return nil, fmt.Errorf("unknown mode %q", a.Mode)
	}
	var errs [3]error
	out.ScaleUpDelay, errs[0] = optionalDuration(a.ScaleUpDelay)
	out.ScaleDownDelay, errs[1] = optionalDuration(a.ScaleDownDelay)
	out.ProvisionDelay, errs[2] = optionalDuration(a.ProvisionDelay)
	if err := errors.Join(errs[:]...); err != nil {
		return nil, err
	}
	known := slices.ContainsFunc(queues, func(q engine.ClusterQueue) bool { return q.Name == a.Queue })
	switch {
	case !known:
		return nil, fmt.Errorf("queue %q is not a configured cluster queue", a.Queue)
	case out.NodeShape[engine.GPU] <= 0 || out.NodeShape[engine.CPU] < 0 || out.NodeShape[engine.Memory] < 0:
		return nil, fmt.Errorf("nodeShape needs a positive gpu count")
	case a.MinNodes < 0 || a.MaxNodes < max(a.MinNodes, 1):
		return nil, fmt.Errorf("need 0 <= minNodes <= maxNodes and maxNodes >= 1")
	}
	return out, nil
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
