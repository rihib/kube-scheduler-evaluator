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
