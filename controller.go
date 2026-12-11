/*
Copyright 2017 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/berrybytes/01cloud-jobs/helper"
	"github.com/berrybytes/01cloud-jobs/model"
	"k8s.io/apimachinery/pkg/fields"
	v1 "k8s.io/client-go/informers/core/v1"
	v12 "k8s.io/client-go/listers/core/v1"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
)

const controllerAgentName = "log-controller"

const (
	// SuccessSynced is used as part of the Event 'reason' when a Foo is synced
	SuccessSynced = "Synced"
	// ErrResourceExists is used as part of the Event 'reason' when a Foo fails
	// to sync due to a Deployment of the same name already existing.
	ErrResourceExists = "ErrResourceExists"

	// MessageResourceExists is the message used for Events when a resource
	// fails to sync due to a Deployment already existing
	MessageResourceExists = "Resource %q already exists and is not managed by Foo"
	// MessageResourceSynced is the message used for an Event fired when log
	// collection starts for a job pod
	MessageResourceSynced = "Log collection started"

	// jobTypeAnnotation marks pods whose logs this controller ships.
	jobTypeAnnotation = "io.kubernetes.job/type"
	jobTypeJob        = "01cloud-jobs"
	jobTypeSchedule   = "01cloud-schedule"
)

// Controller is the controller implementation for Watching logs
type Controller struct {
	// kubeclientset is a standard kubernetes clientset
	kubeclientset kubernetes.Interface
	podLister     v12.PodLister
	podSynced     cache.InformerSynced

	// workqueue is a rate limited work queue. This is used to queue work to be
	// processed instead of performing it as soon as a change happens. This
	// means we can ensure we only process a fixed amount of resources at a
	// time, and makes it easy to ensure we are never processing the same item
	// simultaneously in two different workers.
	workqueue workqueue.TypedRateLimitingInterface[string]
	// recorder is an event recorder for recording Event resources to the
	// Kubernetes API.
	recorder record.EventRecorder

	// inFlight holds the keys of pods whose logs are currently being
	// collected, so repeated events for the same pod do not start a second
	// collector.
	inFlight sync.Map

	// startLogCollection opens a watch on the pod and returns it. It is a
	// field so tests can replace it.
	startLogCollection func(ctx context.Context, pod *corev1.Pod) (watch.Interface, error)
	// collectLogs waits for the pod to finish and ships its logs.
	collectLogs func(pod *corev1.Pod, ref *metav1.OwnerReference, owner string, w watch.Interface)
}

// NewController returns a new log controller
func NewController(
	kubeclientset kubernetes.Interface,
	podInformer v1.PodInformer) *Controller {

	klog.V(4).Info("Creating event broadcaster")
	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: kubeclientset.CoreV1().Events("")})
	recorder := eventBroadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: controllerAgentName})

	controller := &Controller{
		kubeclientset: kubeclientset,
		podLister:     podInformer.Lister(),
		podSynced:     podInformer.Informer().HasSynced,
		workqueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "Logs"},
		),
		recorder: recorder,
	}
	controller.startLogCollection = controller.watchPod
	controller.collectLogs = controller.GetLogs

	klog.Info("Setting up event handlers")
	podInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: controller.handleObject,
	})
	return controller
}

// Run will set up the event handlers for types we are interested in, as well
// as syncing informer caches and starting workers. It will block until stopCh
// is closed, at which point it will shutdown the workqueue and wait for
// workers to finish processing their current work items.
func (c *Controller) Run(threadiness int, stopCh <-chan struct{}) error {
	defer utilruntime.HandleCrash()
	defer c.workqueue.ShutDown()

	// Start the informer factories to begin populating the informer caches
	klog.Info("Starting PodLog controller")

	// Wait for the caches to be synced before starting workers
	klog.Info("Waiting for informer caches to sync")
	if ok := cache.WaitForCacheSync(stopCh, c.podSynced); !ok {
		return fmt.Errorf("failed to wait for caches to sync")
	}

	klog.Info("Starting workers")
	// Launch two workers to process Foo resources
	for i := 0; i < threadiness; i++ {
		go wait.Until(c.runWorker, time.Second, stopCh)
	}

	klog.Info("Started workers")
	<-stopCh
	klog.Info("Shutting down workers")

	return nil
}

// runWorker is a long-running function that will continually call the
// processNextWorkItem function in order to read and process a message on the
// workqueue.
func (c *Controller) runWorker() {
	for c.processNextWorkItem() {
	}
}

// processNextWorkItem will read a single work item off the workqueue and
// attempt to process it, by calling the syncHandler.
func (c *Controller) processNextWorkItem() bool {
	key, shutdown := c.workqueue.Get()

	if shutdown {
		return false
	}

	// We wrap this block in a func so we can defer c.workqueue.Done.
	err := func(key string) error {
		// We call Done here so the workqueue knows we have finished
		// processing this item. We also must remember to call Forget if we
		// do not want this work item being re-queued. For example, we do
		// not call Forget if a transient error occurs, instead the item is
		// put back on the workqueue and attempted again after a back-off
		// period.
		defer c.workqueue.Done(key)
		// Keys are of the form namespace/name. The typed queue guarantees
		// they are strings, so no type assertion is needed.
		// Run the syncHandler, passing it the namespace/name string of the
		// Foo resource to be synced.
		if err := c.syncHandler(key); err != nil {
			// Put the item back on the workqueue to handle any transient errors.
			c.workqueue.AddRateLimited(key)
			return fmt.Errorf("error syncing '%s': %s, requeuing", key, err.Error())
		}
		// Finally, if no error occurs we Forget this item so it does not
		// get queued again until another change happens.
		c.workqueue.Forget(key)
		klog.Infof("Successfully synced '%s'", key)
		return nil
	}(key)

	if err != nil {
		utilruntime.HandleError(err)
		return true
	}

	return true
}

// syncHandler handles a single pod key taken off the workqueue. It looks the
// pod up in the informer cache, and if it is a 01cloud job pod that is not
// already being handled, opens a watch on it and starts shipping its logs in
// the background. Errors are returned so the key is requeued with back-off.
func (c *Controller) syncHandler(key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("invalid resource key: %s", key))
		return nil
	}

	pod, err := c.podLister.Pods(namespace).Get(name)
	if err != nil {
		// The pod may no longer exist, in which case we stop processing.
		if errors.IsNotFound(err) {
			klog.V(4).Infof("pod '%s' in work queue no longer exists", key)
			return nil
		}
		return err
	}

	ownerRef, owner, ok := jobOwner(pod)
	if !ok {
		return nil
	}

	if _, loaded := c.inFlight.LoadOrStore(key, struct{}{}); loaded {
		return nil
	}

	w, err := c.startLogCollection(context.Background(), pod)
	if err != nil {
		c.inFlight.Delete(key)
		return fmt.Errorf("watching pod %s: %w", key, err)
	}

	klog.Infof("Collecting logs for pod '%s' of %s '%s'", key, ownerRef.Kind, ownerRef.Name)
	c.recorder.Event(pod, corev1.EventTypeNormal, SuccessSynced, MessageResourceSynced)
	go func() {
		defer c.inFlight.Delete(key)
		defer utilruntime.HandleCrash()
		c.collectLogs(pod, ownerRef, owner, w)
	}()
	return nil
}

// jobOwner reports whether the pod is a 01cloud job pod. It returns the pod's
// controlling Job reference and the owner name logs are stored under.
func jobOwner(pod *corev1.Pod) (*metav1.OwnerReference, string, bool) {
	ownerRef := metav1.GetControllerOf(pod)
	if ownerRef == nil || ownerRef.Kind != "Job" {
		return nil, "", false
	}
	switch pod.Annotations[jobTypeAnnotation] {
	case jobTypeJob:
		if len(pod.Spec.Containers) == 0 {
			return nil, "", false
		}
		return ownerRef, pod.Spec.Containers[0].Name, true
	case jobTypeSchedule:
		return ownerRef, pod.Namespace + "-schedule", true
	default:
		return nil, "", false
	}
}

// handleObject is the informer event handler. It filters for 01cloud job pods
// and enqueues their namespace/name key for the workers to process.
func (c *Controller) handleObject(obj interface{}) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		utilruntime.HandleError(fmt.Errorf("error decoding object, invalid type %T", obj))
		return
	}
	if _, _, ok := jobOwner(pod); !ok {
		return
	}
	key, err := cache.MetaNamespaceKeyFunc(pod)
	if err != nil {
		utilruntime.HandleError(err)
		return
	}
	c.workqueue.Add(key)
}

// watchPod opens a watch on a single pod.
func (c *Controller) watchPod(ctx context.Context, pod *corev1.Pod) (watch.Interface, error) {
	return c.kubeclientset.CoreV1().Pods(pod.Namespace).Watch(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("metadata.name", pod.Name).String(),
	})
}

// GetLogs waits on the pod watch until the pod finishes or fails, then reads
// its logs and ships them to the 01cloud API.
func (c *Controller) GetLogs(pod *corev1.Pod, ref *metav1.OwnerReference, owner string, watch watch.Interface) {
	ctx := context.Background()
	status := "Error"
	for event := range watch.ResultChan() {
		p, ok := event.Object.(*corev1.Pod)
		if !ok {
			watch.Stop()
			break
		}
		fmt.Printf("Phase => %v", p.Status.Phase)
		if !(p.Status.Phase == "Pending" || p.Status.Phase == "Running" || p.Status.Phase == "") {
			status = string(p.Status.Phase)
			watch.Stop()
			break
		} else {
			for _, s := range p.Status.ContainerStatuses {
				if s.RestartCount > 0 && !s.Ready && p.Status.Phase == "Running" {
					status = "Error"
					watch.Stop()
					break
				}
			}
		}
	}

	req := c.kubeclientset.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{})
	logs := ""
	podLogs, err := req.Stream(ctx)
	if err != nil {
		if err.Error() != "" {
			logs = err.Error()
		} else {
			logs = "Error in opening stream"
		}
		if status == "" {
			status = "Error"
		}
	} else {
		buf := new(bytes.Buffer)
		_, err = io.Copy(buf, podLogs)
		if err != nil {
			logs = "error in copy information from podLogs to buf"
		} else {
			logs = buf.String()
		}
	}
	fmt.Printf("\n\nLogs============>%v", logs)
	//fs, err := helper.CreateFirestoreClient()
	//if err != nil {
	//	log.Fatalf("%v", err)
	//}
	//defer helper.CloseFirestoreClient(fs)
	//helper.StoreEnvironmentLogs(fs,model.Log{
	//	Log: logs,
	//	Status: status,
	//	Owner: pod.Spec.Containers[0].Name,
	//	Type: ref.Kind,
	//	Namespace: pod.Namespace,
	//	PodName: pod.Name,
	//	DateTime: pod.CreationTimestamp.Time,
	//})

	helper.StoreCronJobLogs(model.Log{
		Log:       logs,
		Status:    status,
		Owner:     owner,
		Type:      ref.Kind,
		Namespace: pod.Namespace,
		PodName:   pod.Name,
		DateTime:  pod.CreationTimestamp.Time,
	})
	if podLogs != nil {
		_ = podLogs.Close()
	}
}
