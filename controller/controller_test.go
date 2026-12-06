package controller

import (
	"context"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"kueuelite/engine"
)

type harness struct {
	t    *testing.T
	c    *Controller
	kube *kubefake.Clientset
	dyn  *dynamicfake.FakeDynamicClient
}

func toUnstructured(t *testing.T, obj any) *unstructured.Unstructured {
	t.Helper()
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		t.Fatal(err)
	}
	return &unstructured.Unstructured{Object: m}
}

func cpuQueue(name, cpu string, within string) *ClusterQueue {
	return &ClusterQueue{
		TypeMeta:   metav1.TypeMeta{APIVersion: Group + "/" + Version, Kind: "ClusterQueue"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: ClusterQueueSpec{
			Weight:     1,
			Nominal:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
			Preemption: Preemption{WithinQueue: within},
		},
	}
}

func localQueue(ns, name, cq string) *LocalQueue {
	return &LocalQueue{
		TypeMeta:   metav1.TypeMeta{APIVersion: Group + "/" + Version, Kind: "LocalQueue"},
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       LocalQueueSpec{ClusterQueue: cq},
	}
}

func testJob(name string, created int, cpu string, suspend bool, annotations map[string]string) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "team-a",
			Name:              name,
			Labels:            map[string]string{QueueLabel: "default"},
			Annotations:       annotations,
			CreationTimestamp: metav1.NewTime(time.Date(2026, 1, 1, 0, 0, created, 0, time.UTC)),
		},
		Spec: batchv1.JobSpec{
			Suspend:  &suspend,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{container(cpu, "0")}}},
		},
	}
}

func newHarness(t *testing.T, cq *ClusterQueue, jobs ...*batchv1.Job) *harness {
	t.Helper()
	var objs []runtime.Object
	for _, j := range jobs {
		objs = append(objs, j)
	}
	kube := kubefake.NewClientset(objs...)
	cqObj, lqObj := toUnstructured(t, cq), toUnstructured(t, localQueue("team-a", "default", cq.Name))
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{ClusterQueueGVR: "ClusterQueueList", LocalQueueGVR: "LocalQueueList"},
		cqObj, lqObj)
	c, err := New(kube, dyn)
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, c: c, kube: kube, dyn: dyn}
	h.must(c.queues.GetStore().Add(cqObj))
	h.must(c.locals.GetStore().Add(lqObj))
	for _, j := range jobs {
		h.must(c.jobs.GetStore().Add(j))
	}
	return h
}

func (h *harness) must(err error) {
	h.t.Helper()
	if err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) get(name string) *batchv1.Job {
	h.t.Helper()
	j, err := h.kube.BatchV1().Jobs("team-a").Get(context.Background(), name, metav1.GetOptions{})
	h.must(err)
	return j
}

func (h *harness) refresh(name string) {
	h.t.Helper()
	h.must(h.c.jobs.GetStore().Update(h.get(name)))
	h.must(h.c.syncJob(context.Background(), "team-a/"+name))
	h.must(h.c.cycle(context.Background()))
}

func (h *harness) create(j *batchv1.Job) {
	h.t.Helper()
	_, err := h.kube.BatchV1().Jobs("team-a").Create(context.Background(), j, metav1.CreateOptions{})
	h.must(err)
	h.refresh(j.Name)
}

func (h *harness) setActive(name string, active int32) {
	h.t.Helper()
	j := h.get(name)
	j.Status.Active = active
	_, err := h.kube.BatchV1().Jobs("team-a").UpdateStatus(context.Background(), j, metav1.UpdateOptions{})
	h.must(err)
	h.refresh(name)
}

func patches(actions []k8stesting.Action, subresource string) int {
	n := 0
	for _, a := range actions {
		if a.GetVerb() == "patch" && a.GetSubresource() == subresource {
			n++
		}
	}
	return n
}

func wantSuspended(t *testing.T, j *batchv1.Job, want bool) {
	t.Helper()
	if got := isSuspended(j); got != want {
		t.Errorf("job %s: got suspended %v, want %v", j.Name, got, want)
	}
}

func TestAdmitPatchesAnnotationAndUnsuspends(t *testing.T) {
	h := newHarness(t, cpuQueue("q", "1", ""), testJob("fits", 0, "600m", true, nil), testJob("waits", 1, "600m", true, nil))
	h.must(h.c.resync(context.Background()))
	fits, waits := h.get("fits"), h.get("waits")
	wantSuspended(t, fits, false)
	if got := fits.Annotations[AdmittedAnnotation]; got != "q" {
		t.Errorf("got admitted annotation %q, want %q", got, "q")
	}
	wantSuspended(t, waits, true)
	if _, ok := waits.Annotations[AdmittedAnnotation]; ok {
		t.Errorf("got admitted annotation on a job that does not fit, want none")
	}
}

func TestPreemptSuspendsAndReleasesOnZeroActive(t *testing.T) {
	h := newHarness(t, cpuQueue("q", "1", "LowerPriority"), testJob("low", 0, "1", true, nil))
	h.must(h.c.resync(context.Background()))
	h.setActive("low", 1)
	h.create(testJob("high", 1, "1", true, map[string]string{PriorityAnnotation: "10"}))
	wantSuspended(t, h.get("low"), true)
	wantSuspended(t, h.get("high"), true)
	if got := h.c.tracked["team-a/low"]; !got.evicting {
		t.Fatalf("got low tracked %+v, want evicting", got)
	}
	h.refresh("low")
	if !h.c.tracked["team-a/low"].evicting {
		t.Fatalf("got low released while a pod is still active, want it evicting")
	}
	h.setActive("low", 0)
	if got := h.c.tracked["team-a/low"]; got.evicting || got.admitted {
		t.Errorf("got low tracked %+v, want released and pending", got)
	}
	wantSuspended(t, h.get("high"), false)
}

func TestRestartRecoveryRestoresAdmittedJobs(t *testing.T) {
	running := testJob("running", 0, "1", false, map[string]string{AdmittedAnnotation: "q"})
	running.Status.Active = 1
	h := newHarness(t, cpuQueue("q", "1", ""), running, testJob("queued", 1, "500m", true, nil))
	h.must(h.c.resync(context.Background()))
	snap := h.c.eng.Snapshot()
	if len(snap.Queues) != 1 || snap.Queues[0].Admitted != 1 || snap.Queues[0].Pending != 1 || snap.Queues[0].Usage[engine.CPU] != 1000 {
		t.Errorf("got snapshot %+v, want one admitted using 1000m and one pending", snap.Queues)
	}
	if n := patches(h.kube.Actions(), ""); n != 0 {
		t.Errorf("got %d job patches after recovery, want 0", n)
	}
}

func TestUnsuspendedJobIsSuspended(t *testing.T) {
	h := newHarness(t, cpuQueue("q", "1", ""), testJob("eager", 0, "2", false, nil))
	h.must(h.c.resync(context.Background()))
	wantSuspended(t, h.get("eager"), true)
	if _, ok := h.c.tracked["team-a/eager"]; !ok {
		t.Errorf("got eager untracked, want it submitted")
	}
}

func TestFinishFreesQuota(t *testing.T) {
	h := newHarness(t, cpuQueue("q", "1", ""), testJob("first", 0, "1", true, nil), testJob("second", 1, "1", true, nil))
	h.must(h.c.resync(context.Background()))
	wantSuspended(t, h.get("second"), true)
	first := h.get("first")
	first.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	_, err := h.kube.BatchV1().Jobs("team-a").UpdateStatus(context.Background(), first, metav1.UpdateOptions{})
	h.must(err)
	h.refresh("first")
	wantSuspended(t, h.get("second"), false)
}

func TestRestartRecoveryHoldsQuotaOfTerminatingJob(t *testing.T) {
	terminating := testJob("terminating", 0, "1", true, map[string]string{AdmittedAnnotation: "q"})
	terminating.Status.Active = 1
	h := newHarness(t, cpuQueue("q", "1", ""), terminating, testJob("queued", 1, "1", true, nil))
	h.must(h.c.resync(context.Background()))
	if got := h.c.tracked["team-a/terminating"]; got == nil || !got.evicting {
		t.Fatalf("got terminating tracked %+v, want evicting", got)
	}
	wantSuspended(t, h.get("queued"), true)
	h.setActive("terminating", 0)
	if got := h.c.tracked["team-a/terminating"]; got.evicting || !got.admitted {
		t.Errorf("got terminating tracked %+v, want released and readmitted ahead of the newer job", got)
	}
	wantSuspended(t, h.get("terminating"), false)
	wantSuspended(t, h.get("queued"), true)
}
