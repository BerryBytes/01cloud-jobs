/*
Copyright 2026 BerryBytes and 01cloud jobs contributors.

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
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	kubeinformers "k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
)

func jobPod(name, jobType string, owned bool) *corev1.Pod {
	isController := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   "ns",
			Annotations: map[string]string{},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app"}}},
	}
	if jobType != "" {
		pod.Annotations[jobTypeAnnotation] = jobType
	}
	if owned {
		pod.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: "Job", Name: "job-" + name, Controller: &isController,
		}}
	}
	return pod
}

type fixture struct {
	t       *testing.T
	c       *Controller
	indexer cache.Indexer

	mu        sync.Mutex
	started   []string
	collected chan string
	release   chan struct{}
	watchErr  error
}

func newFixture(t *testing.T, pods ...*corev1.Pod) *fixture {
	t.Helper()
	client := fake.NewSimpleClientset()
	factory := kubeinformers.NewSharedInformerFactory(client, 0)
	podInformer := factory.Core().V1().Pods()

	f := &fixture{
		t:         t,
		c:         NewController(client, podInformer),
		indexer:   podInformer.Informer().GetIndexer(),
		collected: make(chan string, 10),
		release:   make(chan struct{}),
	}
	t.Cleanup(func() { f.c.workqueue.ShutDown() })
	for _, p := range pods {
		if err := f.indexer.Add(p); err != nil {
			t.Fatal(err)
		}
	}
	f.c.startLogCollection = func(_ context.Context, pod *corev1.Pod) (watch.Interface, error) {
		if f.watchErr != nil {
			return nil, f.watchErr
		}
		f.mu.Lock()
		f.started = append(f.started, pod.Name)
		f.mu.Unlock()
		return watch.NewFake(), nil
	}
	f.c.collectLogs = func(pod *corev1.Pod, _ *metav1.OwnerReference, owner string, _ watch.Interface) {
		<-f.release
		f.collected <- pod.Name + "|" + owner
	}
	return f
}

func (f *fixture) startedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.started)
}

func TestHandleObjectEnqueuesOnlyJobPods(t *testing.T) {
	tests := []struct {
		name    string
		pod     *corev1.Pod
		enqueue bool
	}{
		{"job pod", jobPod("a", jobTypeJob, true), true},
		{"schedule pod", jobPod("b", jobTypeSchedule, true), true},
		{"no annotation", jobPod("c", "", true), false},
		{"other annotation", jobPod("d", "something-else", true), false},
		{"not owned by a job", jobPod("e", jobTypeJob, false), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.c.handleObject(tt.pod)
			got := f.c.workqueue.Len()
			if tt.enqueue && got != 1 {
				t.Fatalf("expected pod to be enqueued, queue length %d", got)
			}
			if !tt.enqueue && got != 0 {
				t.Fatalf("expected pod to be skipped, queue length %d", got)
			}
			if tt.enqueue {
				key, _ := f.c.workqueue.Get()
				if key != "ns/"+tt.pod.Name {
					t.Fatalf("unexpected key %q", key)
				}
				f.c.workqueue.Done(key)
			}
		})
	}
}

func TestHandleObjectUnwrapsTombstone(t *testing.T) {
	f := newFixture(t)
	pod := jobPod("a", jobTypeJob, true)
	f.c.handleObject(cache.DeletedFinalStateUnknown{Key: "ns/a", Obj: pod})
	if f.c.workqueue.Len() != 1 {
		t.Fatalf("expected tombstoned pod to be enqueued")
	}
}

func TestProcessNextWorkItemStartsCollection(t *testing.T) {
	pod := jobPod("a", jobTypeSchedule, true)
	f := newFixture(t, pod)

	f.c.handleObject(pod)
	if !f.c.processNextWorkItem() {
		t.Fatal("processNextWorkItem returned false")
	}
	close(f.release)

	select {
	case got := <-f.collected:
		if got != "a|ns-schedule" {
			t.Fatalf("unexpected collection %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("logs were never collected")
	}
}

func TestSyncHandlerDoesNotDuplicateInFlightPods(t *testing.T) {
	pod := jobPod("a", jobTypeJob, true)
	f := newFixture(t, pod)

	for i := 0; i < 3; i++ {
		if err := f.c.syncHandler("ns/a"); err != nil {
			t.Fatal(err)
		}
	}
	if n := f.startedCount(); n != 1 {
		t.Fatalf("expected one collector while in flight, got %d", n)
	}

	close(f.release)
	<-f.collected
	// Once collection finishes the key is released.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, busy := f.c.inFlight.Load("ns/a"); !busy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("in-flight key was never released")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSyncHandlerReturnsWatchErrorForRequeue(t *testing.T) {
	pod := jobPod("a", jobTypeJob, true)
	f := newFixture(t, pod)
	f.watchErr = errors.New("boom")

	if err := f.c.syncHandler("ns/a"); err == nil {
		t.Fatal("expected error so the key is requeued")
	}
	if _, busy := f.c.inFlight.Load("ns/a"); busy {
		t.Fatal("failed pod must not stay marked in flight")
	}
}

func TestSyncHandlerIgnoresMissingPod(t *testing.T) {
	f := newFixture(t)
	if err := f.c.syncHandler("ns/gone"); err != nil {
		t.Fatalf("missing pod should not error, got %v", err)
	}
	if f.startedCount() != 0 {
		t.Fatal("no collection should start for a missing pod")
	}
}
