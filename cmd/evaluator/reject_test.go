package evaluator

import (
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

func runWithPolicy(
	t *testing.T, policy definition.UnschedulablePolicy, generator func(chan<- definition.Event),
) []map[string]any {
	t.Helper()
	w := &fakeRecordWriter{}
	scenario := WithScenario(
		"test", 1, generator, testIdentity(), definition.KubeSchedulerSpec{},
		definition.WithUnschedulablePolicy(policy),
	)
	if code := runScenarioExitCode(t, w, scenario); code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	return w.linesCopy()
}

func taskIDOfCreated(t *testing.T, lines []map[string]any, componentID string) string {
	t.Helper()
	for _, l := range findTransitions(lines, "create_task", componentID) {
		if id, _ := l["task_id"].(string); id != "" {
			return id
		}
	}
	t.Fatalf("no create_task line for instance %s", componentID)
	return ""
}

func TestRun_WaitUnschedulable_PlacesAPodThatDidNotFitOnceANodeFreesUp(t *testing.T) {
	lines := runWithPolicy(t, definition.WaitUnschedulable, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("2", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("first", "2", 0, 10*time.Second), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("second", "2", 0, 10*time.Second), 0)
	})

	if got := len(findTransitions(lines, "reject", "")); got != 0 {
		t.Errorf("got %d reject lines, want none when the run waits", got)
	}
	if got := len(findTransitions(lines, "assign_node", "")); got != 4 {
		t.Errorf("got %d assign_node lines, want 4 (two Pods, each recording its node and its allocation)", got)
	}
	if got := len(findTransitions(lines, "complete", "")); got != 2 {
		t.Errorf("got %d complete lines, want 2", got)
	}
}

func TestRun_RejectUnschedulable_RecordsThePodThatNoNodeCanHoldAsRejected(t *testing.T) {
	lines := runWithPolicy(t, definition.RejectUnschedulable, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("2", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("toobig", "4", 0, time.Hour), 0)
	})

	rejects := findTransitions(lines, "reject", "")
	if len(rejects) != 1 {
		t.Fatalf("got %d reject lines, want 1: %v", len(rejects), rejects)
	}
	r := rejects[0]
	if r["state"] != "instance_status" || r["before"] != "pending" || r["after"] != "rejected" {
		t.Errorf("reject line = %v, want instance_status pending -> rejected", r)
	}
	instance, _ := r["component_id"].(string)
	if want := taskIDOfCreated(t, lines, instance); r["task_id"] != want {
		t.Errorf("reject line task_id = %v, want %v, the task of the instance created", r["task_id"], want)
	}
	if got := len(findTransitions(lines, "delete", "")); got != 0 {
		t.Errorf("got %d delete lines, want none: rejecting is not deleting", got)
	}
}

func TestRun_RejectUnschedulable_DoesNotPlaceTheRejectedPodWhenANodeFreesUp(t *testing.T) {
	lines := runWithPolicy(t, definition.RejectUnschedulable, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("2", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("first", "2", 0, 10*time.Second), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("second", "2", 0, time.Hour), 0)
	})

	if got := len(findTransitions(lines, "reject", "")); got != 1 {
		t.Errorf("got %d reject lines, want 1", got)
	}
	if got := len(findTransitions(lines, "recreate", "")); got != 0 {
		t.Errorf("got %d recreate lines, want none: the rejected task must not be created again", got)
	}
	if got := len(findTransitions(lines, "assign_node", "")); got != 2 {
		t.Errorf("got %d assign_node lines, want 2 (only the Pod that fit: its node and its allocation)", got)
	}
}
