package controller

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	Group              = "kueuelite.dev"
	Version            = "v1alpha1"
	QueueLabel         = "kueuelite.dev/queue"
	PriorityAnnotation = "kueuelite.dev/priority"
	AdmittedAnnotation = "kueuelite.dev/admitted"
	GPUResource        = corev1.ResourceName("nvidia.com/gpu")
)

var (
	ClusterQueueGVR = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "clusterqueues"}
	LocalQueueGVR   = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "localqueues"}
)

type ClusterQueue struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ClusterQueueSpec   `json:"spec"`
	Status            ClusterQueueStatus `json:"status,omitempty"`
}

type ClusterQueueSpec struct {
	Cohort         string              `json:"cohort,omitempty"`
	Weight         int64               `json:"weight,omitempty"`
	Nominal        corev1.ResourceList `json:"nominal,omitempty"`
	BorrowingLimit corev1.ResourceList `json:"borrowingLimit,omitempty"`
	Preemption     Preemption          `json:"preemption,omitempty"`
}

type Preemption struct {
	WithinQueue         string `json:"withinQueue,omitempty"`
	ReclaimWithinCohort string `json:"reclaimWithinCohort,omitempty"`
	FairShare           bool   `json:"fairShare,omitempty"`
}

type ClusterQueueStatus struct {
	Pending  int                 `json:"pending"`
	Admitted int                 `json:"admitted"`
	Usage    corev1.ResourceList `json:"usage,omitempty"`
}

type LocalQueue struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              LocalQueueSpec `json:"spec"`
}

type LocalQueueSpec struct {
	ClusterQueue string `json:"clusterQueue"`
}
