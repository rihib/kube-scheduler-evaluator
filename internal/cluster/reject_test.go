package cluster

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakeclientset "k8s.io/client-go/kubernetes/fake"
)

func settleWithAnUnplaceablePod(t *testing.T, m *manager, fakeClient *fakeclientset.Clientset) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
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
	return ctx
}

func TestRejectUnscheduled_doesNotWarnThatTheRejectedPodHadNoScheduledAt(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	m, fakeClient := newTestRunningManager(t, definition.KubeSchedulerSpec{})
	ctx := settleWithAnUnplaceablePod(t, m, fakeClient)

	if err := m.RejectUnscheduled(ctx); err != nil {
		t.Fatalf("RejectUnscheduled: %v", err)
	}

	if strings.Contains(logs.String(), "scheduledAtMap") {
		t.Errorf("rejecting an unplaced pod logged a warning about scheduledAtMap: %s", logs.String())
	}
}

func TestRejectUnscheduled_returnsOnceTheInformerNoLongerShowsTheRejectedPod(t *testing.T) {
	specs := map[string]definition.SchedulerSpec{
		"kube-scheduler の道": definition.KubeSchedulerSpec{},
		"カスタムスケジューラの道":      definition.CustomSchedulerSpec{New: func() (definition.Scheduler, error) { return noDecisionScheduler{}, nil }},
	}
	for name, spec := range specs {
		t.Run(name, func(t *testing.T) {
			m, fakeClient := newTestRunningManager(t, spec)
			ctx := settleWithAnUnplaceablePod(t, m, fakeClient)

			if err := m.RejectUnscheduled(ctx); err != nil {
				t.Fatalf("RejectUnscheduled: %v", err)
			}

			pods, err := m.ListPodsByPhase(corev1.PodPending)
			if err != nil {
				t.Fatalf("ListPodsByPhase: %v", err)
			}
			if len(pods) != 0 {
				t.Fatalf("the informer still shows %d pending pod(s) right after RejectUnscheduled returned", len(pods))
			}
		})
	}
}
