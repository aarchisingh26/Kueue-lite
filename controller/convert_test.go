package controller

import (
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"kueuelite/engine"
)

func container(cpu, mem string) corev1.Container {
	return corev1.Container{Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(mem),
	}}}
}

func sidecar(cpu, mem string) corev1.Container {
	c := container(cpu, mem)
	always := corev1.ContainerRestartPolicyAlways
	c.RestartPolicy = &always
	return c
}

func TestPodRequest(t *testing.T) {
	gpuLimit := corev1.Container{Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{GPUResource: resource.MustParse("2")}}}
	tests := []struct {
		name string
		spec corev1.PodSpec
		want engine.Vector
	}{
		{"containers sum", corev1.PodSpec{Containers: []corev1.Container{container("500m", "1Gi"), container("250m", "1Gi")}}, engine.Vector{750, 2 << 30, 0}},
		{"init container dominates", corev1.PodSpec{
			InitContainers: []corev1.Container{container("2", "512Mi")},
			Containers:     []corev1.Container{container("500m", "1Gi")},
		}, engine.Vector{2000, 1 << 30, 0}},
		{"max over init containers", corev1.PodSpec{
			InitContainers: []corev1.Container{container("1", "256Mi"), container("3", "128Mi")},
			Containers:     []corev1.Container{container("500m", "1Gi")},
		}, engine.Vector{3000, 1 << 30, 0}},
		{"sidecar adds to containers", corev1.PodSpec{
			InitContainers: []corev1.Container{sidecar("100m", "64Mi"), container("1", "64Mi")},
			Containers:     []corev1.Container{container("500m", "1Gi")},
		}, engine.Vector{1100, 1<<30 + 64<<20, 0}},
		{"limits stand in for missing requests", corev1.PodSpec{Containers: []corev1.Container{gpuLimit}}, engine.Vector{0, 0, 2}},
		{"overhead added", corev1.PodSpec{
			Containers: []corev1.Container{container("1", "1Gi")},
			Overhead:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
		}, engine.Vector{1100, 1 << 30, 0}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := podRequest(tc.spec); got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestJobWorkload(t *testing.T) {
	three := int32(3)
	created := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "team-a", Name: "train",
			CreationTimestamp: metav1.NewTime(created),
			Annotations:       map[string]string{PriorityAnnotation: "-5"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: &three,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{container("4", "1Gi")},
				Containers:     []corev1.Container{container("1", "2Gi")},
			}},
		},
	}
	got, err := jobWorkload(job, "cq")
	if err != nil {
		t.Fatal(err)
	}
	want := engine.Workload{ID: "team-a/train", Queue: "cq", Priority: -5, Created: created, Request: engine.Vector{12000, 6 << 30, 0}}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
	job.Annotations[PriorityAnnotation] = "high"
	if _, err := jobWorkload(job, "cq"); err == nil {
		t.Errorf("got nil error for a non-numeric priority, want error")
	}
}

func TestEngineQueue(t *testing.T) {
	cq := &ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: ClusterQueueSpec{
			Cohort:         "research",
			Nominal:        corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("64"), GPUResource: resource.MustParse("8")},
			BorrowingLimit: corev1.ResourceList{GPUResource: resource.MustParse("4")},
			Preemption:     Preemption{WithinQueue: "LowerPriority", ReclaimWithinCohort: "Any", FairShare: true},
		},
	}
	got, err := engineQueue(cq)
	if err != nil {
		t.Fatal(err)
	}
	want := engine.ClusterQueue{
		Name:           "team-a",
		Cohort:         "research",
		Nominal:        engine.Vector{64000, 0, 8},
		BorrowingLimit: engine.Vector{engine.Unlimited, engine.Unlimited, 4},
		Weight:         1,
		Preemption:     engine.PreemptionPolicy{WithinQueue: engine.WithinQueueLowerPriority, ReclaimWithinCohort: engine.ReclaimAny, FairShare: true},
	}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
	cq.Spec.Preemption.WithinQueue = "Sometimes"
	if _, err := engineQueue(cq); err == nil {
		t.Errorf("got nil error for an unknown policy, want error")
	}
}
