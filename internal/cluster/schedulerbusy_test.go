package cluster

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerapi "k8s.io/kubernetes/pkg/scheduler/apis/config"
	schedulerlatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

const heldFilterName = "HeldFilter"

type heldFilter struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (*heldFilter) Name() string { return heldFilterName }

func (f *heldFilter) Filter(context.Context, *framework.CycleState, *corev1.Pod, *framework.NodeInfo) *framework.Status {
	f.once.Do(func() { close(f.entered) })
	<-f.release
	return nil
}

func schedulerSpecWithFilter(t *testing.T, filter framework.FilterPlugin) definition.KubeSchedulerSpec {
	t.Helper()
	cfg, err := schedulerlatest.Default()
	if err != nil {
		t.Fatalf("schedulerlatest.Default: %v", err)
	}
	profile := cfg.Profiles[0]
	profile.Plugins.Filter.Enabled = append(profile.Plugins.Filter.Enabled, schedulerapi.Plugin{Name: filter.Name()})
	return definition.KubeSchedulerSpec{
		Registry: frameworkruntime.Registry{
			filter.Name(): func(context.Context, apiruntime.Object, framework.Handle) (framework.Plugin, error) {
				return filter, nil
			},
		},
		Options: []scheduler.Option{scheduler.WithProfiles(profile)},
	}
}

func TestWaitForScheduler_listsPodsOnlyToSyncReplicaSetsWhileAPodIsBeingScheduled(t *testing.T) {
	filter := &heldFilter{entered: make(chan struct{}), release: make(chan struct{})}
	m, fakeClient := newTestRunningManager(t, schedulerSpecWithFilter(t, filter))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	releaseFilter := sync.OnceFunc(func() { close(filter.release) })
	defer releaseFilter()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
		Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:  resource.MustParse("4"),
			corev1.ResourcePods: resource.MustParse("10"),
		}},
	}
	if _, err := fakeClient.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create the node: %v", err)
	}
	if _, err := fakeClient.CoreV1().Pods("default").Create(ctx, testPod("pod-1"), metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create the pod: %v", err)
	}
	select {
	case <-filter.entered:
	case <-ctx.Done():
		t.Fatalf("the scheduler did not start scheduling the pod: %v", ctx.Err())
	}
	var held atomic.Bool
	held.Store(true)
	var listsWhileHeld atomic.Int64
	fakeClient.PrependReactor("list", "pods", func(clienttesting.Action) (bool, apiruntime.Object, error) {
		if held.Load() {
			listsWhileHeld.Add(1)
		}
		return false, nil, nil
	})
	time.AfterFunc(200*time.Millisecond, func() {
		held.Store(false)
		releaseFilter()
	})

	if err := m.WaitForScheduler(ctx); err != nil {
		t.Fatalf("WaitForScheduler: %v", err)
	}

	if got := listsWhileHeld.Load(); got != 1 {
		t.Errorf("WaitForScheduler listed all the pods %d times while the pod was being scheduled, want 1 (the sync of the replicasets, before it starts waiting)", got)
	}
	pod, err := fakeClient.CoreV1().Pods("default").Get(ctx, "pod-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get the pod: %v", err)
	}
	if pod.Spec.NodeName != "node-1" {
		t.Errorf("pod-1 is on node %q when WaitForScheduler returns, want node-1", pod.Spec.NodeName)
	}
}
