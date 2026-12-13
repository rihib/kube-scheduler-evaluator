package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/internal/clock"
	"github.com/pfnet/kube-scheduler-evaluator/internal/consts"
	"github.com/pfnet/kube-scheduler-evaluator/internal/metric"
	"github.com/pfnet/kube-scheduler-evaluator/internal/record"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakeclientset "k8s.io/client-go/kubernetes/fake"
)

type noDecisionScheduler struct{}

func (noDecisionScheduler) Schedule(context.Context, definition.ClusterState) ([]definition.Decision, error) {
	return nil, nil
}

func newTestRunningManager(t *testing.T, schedulerSpec definition.SchedulerSpec) (*manager, *fakeclientset.Clientset) {
	t.Helper()
	c, err := consts.NewConsts(
		"tester",
		[]definition.Scenario{definition.NewScenario("test", 1, func(chan<- definition.Event) {}, definition.RunIdentity{}, schedulerSpec)},
		time.Now(),
		nil,
	)
	if err != nil {
		t.Fatalf("consts.NewConsts: %v", err)
	}
	metricManager, err := metric.NewManager(c)
	if err != nil {
		t.Fatalf("metric.NewManager: %v", err)
	}
	metricManager.SetScenarioID("scenario-test")
	mng, err := NewManager(
		c, metricManager,
		func(record.RunInfo) (record.Writer, error) { return discardRecordWriter{}, nil },
		func() (string, error) { return "evaluator-commit", nil },
		func() (string, error) { return "hardware", nil },
	)
	if err != nil {
		t.Fatalf("cluster.NewManager: %v", err)
	}
	clock.SetVirtualTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	ctx := context.Background()
	if err := InitCluster(ctx, mng, schedulerSpec, definition.RunIdentity{}, nil); err != nil {
		t.Fatalf("cluster.InitCluster: %v", err)
	}
	t.Cleanup(func() {
		if err := StopCluster(ctx, mng); err != nil {
			t.Errorf("cluster.StopCluster: %v", err)
		}
	})
	m, ok := mng.(*manager)
	if !ok {
		t.Fatalf("cluster.NewManager returned %T, want *manager", mng)
	}
	fakeClient, ok := m.client.(*fakeclientset.Clientset)
	if !ok {
		t.Fatalf("the internal-mode client is %T, want *fake.Clientset", m.client)
	}
	return m, fakeClient
}

func TestWaitForScheduler_discardsTheActionsTheFakeAPIServerRecorded(t *testing.T) {
	tests := []struct {
		name string
		spec definition.SchedulerSpec
	}{
		{"kube-scheduler の道", definition.KubeSchedulerSpec{}},
		{"カスタムスケジューラの道", definition.CustomSchedulerSpec{New: func() (definition.Scheduler, error) { return noDecisionScheduler{}, nil }}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, fakeClient := newTestRunningManager(t, tt.spec)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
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
			if len(fakeClient.Actions()) == 0 {
				t.Fatalf("creating a pod recorded no action, so this test cannot tell whether WaitForScheduler discards them")
			}

			if err := m.WaitForScheduler(ctx); err != nil {
				t.Fatalf("WaitForScheduler: %v", err)
			}

			if got := fakeClient.Actions(); len(got) != 0 {
				t.Errorf("the fake API server kept %d recorded actions after WaitForScheduler, first: %v", len(got), got[0])
			}
		})
	}
}

func TestRejectUnscheduled_discardsTheActionsTheFakeAPIServerRecorded(t *testing.T) {
	tests := []struct {
		name string
		spec definition.SchedulerSpec
	}{
		{"kube-scheduler の道", definition.KubeSchedulerSpec{}},
		{"カスタムスケジューラの道", definition.CustomSchedulerSpec{New: func() (definition.Scheduler, error) { return noDecisionScheduler{}, nil }}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, fakeClient := newTestRunningManager(t, tt.spec)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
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
			unplaceable := testPod("pod-1")
			unplaceable.Spec.NodeSelector = map[string]string{"no-such-label": "x"}
			if _, err := fakeClient.CoreV1().Pods("default").Create(ctx, unplaceable, metav1.CreateOptions{}); err != nil {
				t.Fatalf("failed to create the pod: %v", err)
			}
			if err := m.WaitForScheduler(ctx); err != nil {
				t.Fatalf("WaitForScheduler: %v", err)
			}

			if err := m.RejectUnscheduled(ctx); err != nil {
				t.Fatalf("RejectUnscheduled: %v", err)
			}

			if pods, err := fakeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{}); err != nil || len(pods.Items) != 0 {
				t.Fatalf("the unplaced pod is still in the fake API server: %v (err %v)", pods, err)
			}
			if got := fakeClient.Actions(); len(got) != 0 {
				t.Errorf("the fake API server kept %d recorded actions after RejectUnscheduled, first: %v", len(got), got[0])
			}
		})
	}
}
