package engine

import (
	"errors"
	"time"
)

var (
	ErrUnknownQueue      = errors.New("unknown cluster queue")
	ErrUnknownWorkload   = errors.New("unknown workload")
	ErrDuplicateWorkload = errors.New("duplicate workload")
	ErrNotEvicting       = errors.New("workload is not evicting")
)

type WorkloadID string

type Workload struct {
	ID       WorkloadID
	Queue    string
	Priority int32
	Created  time.Time
	Request  Vector
}

type WithinQueuePolicy int

const (
	WithinQueueNever WithinQueuePolicy = iota
	WithinQueueLowerPriority
)

type ReclaimPolicy int

const (
	ReclaimNever ReclaimPolicy = iota
	ReclaimAny
)

type PreemptionPolicy struct {
	WithinQueue         WithinQueuePolicy
	ReclaimWithinCohort ReclaimPolicy
	FairShare           bool
}

type ClusterQueue struct {
	Name           string
	Cohort         string
	Nominal        Vector
	BorrowingLimit Vector
	Weight         int64
	Preemption     PreemptionPolicy
}

type Config struct {
	StrictFIFO bool
}

type DecisionKind int

const (
	Admit DecisionKind = iota
	Preempt
)

func (k DecisionKind) String() string {
	if k == Admit {
		return "Admit"
	}
	return "Preempt"
}

type PreemptReason int

const (
	NoReason PreemptReason = iota
	WithinQueue
	Reclaim
	FairShare
)

func (r PreemptReason) String() string {
	switch r {
	case WithinQueue:
		return "WithinQueue"
	case Reclaim:
		return "Reclaim"
	case FairShare:
		return "FairShare"
	}
	return "None"
}

type Decision struct {
	Kind      DecisionKind
	Workload  WorkloadID
	Borrowing bool
	Reason    PreemptReason
}

type QueueStatus struct {
	Name          string
	Cohort        string
	Pending       int
	Admitted      int
	Usage         Vector
	DominantShare float64
}

type Snapshot struct {
	Queues []QueueStatus
}
