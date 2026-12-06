package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	"k8s.io/client-go/tools/cache"

	"kueuelite/engine"
)

const eventBuffer = 1024

type eventKind int

const (
	jobEvent eventKind = iota
	clusterQueueEvent
	localQueueEvent
)

type event struct {
	kind eventKind
	key  string
}

type tracked struct {
	queue    string
	admitted bool
	evicting bool
}

type Controller struct {
	kube       kubernetes.Interface
	dyn        dynamic.Interface
	eng        *engine.Engine
	metrics    *Metrics
	jobFactory informers.SharedInformerFactory
	dynFactory dynamicinformer.DynamicSharedInformerFactory
	jobs       cache.SharedIndexInformer
	jobLister  batchlisters.JobLister
	queues     cache.SharedIndexInformer
	locals     cache.SharedIndexInformer
	events     chan event
	done       chan struct{}
	tracked    map[engine.WorkloadID]*tracked
	retries    retryQueue
	statuses   statusWriter
	synced     atomic.Bool
}

func New(kube kubernetes.Interface, dyn dynamic.Interface) (*Controller, error) {
	jf := informers.NewSharedInformerFactoryWithOptions(kube, 0, informers.WithTweakListOptions(func(o *metav1.ListOptions) {
		o.LabelSelector = QueueLabel
	}))
	df := dynamicinformer.NewDynamicSharedInformerFactory(dyn, 0)
	c := &Controller{
		kube:       kube,
		dyn:        dyn,
		eng:        engine.New(engine.Config{}),
		metrics:    NewMetrics(),
		jobFactory: jf,
		dynFactory: df,
		jobs:       jf.Batch().V1().Jobs().Informer(),
		jobLister:  jf.Batch().V1().Jobs().Lister(),
		queues:     df.ForResource(ClusterQueueGVR).Informer(),
		locals:     df.ForResource(LocalQueueGVR).Informer(),
		events:     make(chan event, eventBuffer),
		done:       make(chan struct{}),
		tracked:    map[engine.WorkloadID]*tracked{},
		statuses:   newStatusWriter(),
	}
	for inf, kind := range map[cache.SharedIndexInformer]eventKind{c.jobs: jobEvent, c.queues: clusterQueueEvent, c.locals: localQueueEvent} {
		if _, err := inf.AddEventHandler(c.handler(kind)); err != nil {
			return nil, fmt.Errorf("add event handler: %w", err)
		}
	}
	return c, nil
}

func (c *Controller) handler(kind eventKind) cache.ResourceEventHandlerFuncs {
	send := func(obj any) {
		key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
		if err != nil {
			slog.Error("event key", "err", err)
			return
		}
		select {
		case c.events <- event{kind: kind, key: key}:
		case <-c.done:
		}
	}
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    send,
		UpdateFunc: func(_, obj any) { send(obj) },
		DeleteFunc: send,
	}
}

func (c *Controller) Run(ctx context.Context) error {
	defer c.dynFactory.Shutdown()
	defer c.jobFactory.Shutdown()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer close(c.done)
	c.jobFactory.Start(ctx.Done())
	c.dynFactory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), c.jobs.HasSynced, c.queues.HasSynced, c.locals.HasSynced) {
		return fmt.Errorf("wait for cache sync: %w", context.Cause(ctx))
	}
	if err := c.resync(ctx); err != nil {
		return err
	}
	c.synced.Store(true)
	slog.Info("caches synced", "workloads", len(c.tracked))
	return c.loop(ctx)
}

func (c *Controller) loop(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		var err error
		select {
		case <-ctx.Done():
			return nil
		case ev := <-c.events:
			err = c.handleAll(ctx, ev)
		case <-ticker.C:
			c.statuses.flush(ctx, c.dyn)
		case <-c.retries.ready():
			err = c.retryDue(ctx)
		}
		if err == nil {
			err = c.cycle(ctx)
		}
		if err != nil {
			return err
		}
	}
}

func (c *Controller) handleAll(ctx context.Context, ev event) error {
	for {
		if err := c.handle(ctx, ev); err != nil {
			return err
		}
		select {
		case ev = <-c.events:
		default:
			return nil
		}
	}
}

func (c *Controller) handle(ctx context.Context, ev event) error {
	switch ev.kind {
	case jobEvent:
		return c.syncJob(ctx, ev.key)
	case clusterQueueEvent:
		c.syncClusterQueue(ev.key)
	}
	return c.resyncJobs(ctx)
}

func (c *Controller) resync(ctx context.Context) error {
	for _, key := range c.queues.GetStore().ListKeys() {
		c.syncClusterQueue(key)
	}
	if err := c.resyncJobs(ctx); err != nil {
		return err
	}
	return c.cycle(ctx)
}

func (c *Controller) resyncJobs(ctx context.Context) error {
	jobs, err := c.jobLister.List(labels.Everything())
	if err != nil {
		return fmt.Errorf("list jobs: %w", err)
	}
	for _, job := range jobs {
		if err := c.syncJob(ctx, job.Namespace+"/"+job.Name); err != nil {
			return err
		}
	}
	return nil
}

func (c *Controller) syncClusterQueue(name string) {
	obj, exists, err := c.queues.GetStore().GetByKey(name)
	if err != nil {
		slog.Error("read cluster queue", "queue", name, "err", err)
		return
	}
	if !exists {
		if err := c.eng.DeleteQueue(name); err != nil && !errors.Is(err, engine.ErrUnknownQueue) {
			slog.Error("delete cluster queue", "queue", name, "err", err)
		}
		c.statuses.forget(name)
		return
	}
	var cq ClusterQueue
	if err := fromUnstructured(obj, &cq); err != nil {
		slog.Error("decode cluster queue", "queue", name, "err", err)
		return
	}
	q, err := engineQueue(&cq)
	if err == nil {
		err = c.eng.UpsertQueue(q)
	}
	if err != nil {
		slog.Error("invalid cluster queue", "queue", name, "err", err)
	}
}

func (c *Controller) syncJob(ctx context.Context, key string) error {
	id := engine.WorkloadID(key)
	job, ok := c.job(key)
	t, known := c.tracked[id]
	if !ok || finished(job) || job.Labels[QueueLabel] == "" {
		if known {
			return c.finish(id)
		}
		return nil
	}
	if !known {
		return c.track(ctx, job)
	}
	suspended := isSuspended(job)
	switch {
	case t.evicting && suspended && job.Status.Active == 0:
		if err := c.eng.Release(id); err != nil {
			return fmt.Errorf("release: %w", err)
		}
		t.evicting, t.admitted = false, false
		slog.Info("released", "workload", id, "queue", t.queue)
	case !t.admitted && !suspended:
		c.suspend(ctx, job)
	}
	return nil
}

func (c *Controller) track(ctx context.Context, job *batchv1.Job) error {
	to := job.Annotations[AdmittedAnnotation]
	switch {
	case to != "" && !isSuspended(job):
		return c.register(job, to, &tracked{admitted: true})
	case to != "" && job.Status.Active > 0:
		return c.register(job, to, &tracked{admitted: true, evicting: true})
	}
	cq, ok := c.clusterQueueFor(job)
	if !ok {
		return nil
	}
	if !isSuspended(job) {
		c.suspend(ctx, job)
	}
	return c.register(job, cq, &tracked{})
}

func (c *Controller) register(job *batchv1.Job, cq string, t *tracked) error {
	w, err := jobWorkload(job, cq)
	if err != nil {
		slog.Error("invalid job", "err", err)
		return nil
	}
	switch {
	case t.evicting:
		err = c.eng.RestoreEvicting(w)
	case t.admitted:
		err = c.eng.Restore(w)
	default:
		err = c.eng.Submit(w)
	}
	if errors.Is(err, engine.ErrUnknownQueue) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("register job: %w", err)
	}
	t.queue = cq
	c.tracked[w.ID] = t
	return nil
}

func (c *Controller) finish(id engine.WorkloadID) error {
	if err := c.eng.Finish(id); err != nil {
		return fmt.Errorf("finish: %w", err)
	}
	delete(c.tracked, id)
	c.retries.forget(id)
	slog.Info("finished", "workload", id)
	return nil
}

func (c *Controller) job(key string) (*batchv1.Job, bool) {
	ns, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return nil, false
	}
	job, err := c.jobLister.Jobs(ns).Get(name)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			slog.Error("read job", "job", key, "err", err)
		}
		return nil, false
	}
	return job, true
}

func (c *Controller) clusterQueueFor(job *batchv1.Job) (string, bool) {
	obj, exists, err := c.locals.GetStore().GetByKey(job.Namespace + "/" + job.Labels[QueueLabel])
	if err != nil || !exists {
		return "", false
	}
	var lq LocalQueue
	if err := fromUnstructured(obj, &lq); err != nil || lq.Spec.ClusterQueue == "" {
		slog.Error("invalid local queue", "namespace", job.Namespace, "name", job.Labels[QueueLabel], "err", err)
		return "", false
	}
	return lq.Spec.ClusterQueue, true
}

func isSuspended(job *batchv1.Job) bool {
	return job.Spec.Suspend != nil && *job.Spec.Suspend
}

func finished(job *batchv1.Job) bool {
	for _, cond := range job.Status.Conditions {
		if (cond.Type == batchv1.JobComplete || cond.Type == batchv1.JobFailed) && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}
