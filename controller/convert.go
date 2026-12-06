package controller

import (
	"fmt"
	"strconv"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"kueuelite/engine"
)

var resourceNames = [engine.NumResources]corev1.ResourceName{
	engine.CPU:    corev1.ResourceCPU,
	engine.Memory: corev1.ResourceMemory,
	engine.GPU:    GPUResource,
}

func quantityValue(r engine.Resource, q resource.Quantity) int64 {
	if r == engine.CPU {
		return q.MilliValue()
	}
	return q.Value()
}

func vectorOf(rl corev1.ResourceList, unset int64) engine.Vector {
	var v engine.Vector
	for r, name := range resourceNames {
		q, ok := rl[name]
		if !ok {
			v[r] = unset
			continue
		}
		v[r] = quantityValue(engine.Resource(r), q)
	}
	return v
}

func resourceListOf(v engine.Vector) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity(v[engine.CPU], resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(v[engine.Memory], resource.BinarySI),
		GPUResource:           *resource.NewQuantity(v[engine.GPU], resource.DecimalSI),
	}
}

func fromUnstructured(obj any, into any) error {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return fmt.Errorf("got %T, want *unstructured.Unstructured", obj)
	}
	return runtime.DefaultUnstructuredConverter.FromUnstructured(u.UnstructuredContent(), into)
}

func engineQueue(cq *ClusterQueue) (engine.ClusterQueue, error) {
	q := engine.ClusterQueue{
		Name:           cq.Name,
		Cohort:         cq.Spec.Cohort,
		Weight:         max(cq.Spec.Weight, 1),
		Nominal:        vectorOf(cq.Spec.Nominal, 0),
		BorrowingLimit: vectorOf(cq.Spec.BorrowingLimit, engine.Unlimited),
	}
	switch p := cq.Spec.Preemption.WithinQueue; p {
	case "", "Never":
	case "LowerPriority":
		q.Preemption.WithinQueue = engine.WithinQueueLowerPriority
	default:
		return q, fmt.Errorf("cluster queue %q: unknown withinQueue %q", cq.Name, p)
	}
	switch p := cq.Spec.Preemption.ReclaimWithinCohort; p {
	case "", "Never":
	case "Any":
		q.Preemption.ReclaimWithinCohort = engine.ReclaimAny
	default:
		return q, fmt.Errorf("cluster queue %q: unknown reclaimWithinCohort %q", cq.Name, p)
	}
	q.Preemption.FairShare = cq.Spec.Preemption.FairShare
	return q, nil
}

func containerRequest(c corev1.Container) engine.Vector {
	var v engine.Vector
	for r, name := range resourceNames {
		q, ok := c.Resources.Requests[name]
		if !ok {
			q, ok = c.Resources.Limits[name]
		}
		if ok {
			v[r] = quantityValue(engine.Resource(r), q)
		}
	}
	return v
}

func podRequest(spec corev1.PodSpec) engine.Vector {
	var containers engine.Vector
	for _, c := range spec.Containers {
		containers = containers.Add(containerRequest(c))
	}
	var sidecars, initPeak engine.Vector
	for _, c := range spec.InitContainers {
		req := containerRequest(c)
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sidecars = sidecars.Add(req)
			initPeak = initPeak.Max(sidecars)
			continue
		}
		initPeak = initPeak.Max(sidecars.Add(req))
	}
	return containers.Add(sidecars).Max(initPeak).Add(vectorOf(spec.Overhead, 0))
}

func jobWorkload(job *batchv1.Job, clusterQueue string) (engine.Workload, error) {
	var prio int32
	if s, ok := job.Annotations[PriorityAnnotation]; ok {
		p, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return engine.Workload{}, fmt.Errorf("job %s/%s: priority annotation %q: %w", job.Namespace, job.Name, s, err)
		}
		prio = int32(p)
	}
	parallelism := int64(1)
	if job.Spec.Parallelism != nil {
		parallelism = int64(*job.Spec.Parallelism)
	}
	pod := podRequest(job.Spec.Template.Spec)
	var total engine.Vector
	for r := range total {
		total[r] = pod[r] * parallelism
	}
	return engine.Workload{
		ID:       workloadID(job.Namespace, job.Name),
		Queue:    clusterQueue,
		Priority: prio,
		Created:  job.CreationTimestamp.Time,
		Request:  total,
	}, nil
}

func workloadID(namespace, name string) engine.WorkloadID {
	return engine.WorkloadID(namespace + "/" + name)
}
