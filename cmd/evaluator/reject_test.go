package evaluator

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func TestRun_RejectUnschedulable_RejectsEachPodThatNoNodeCanHold(t *testing.T) {
	lines := runWithPolicy(t, definition.RejectUnschedulable, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("2", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("big-a", "4", 0, time.Hour), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("big-b", "8", 0, time.Hour), 0)
	})

	rejects := findTransitions(lines, "reject", "")
	if len(rejects) != 2 {
		t.Fatalf("got %d reject lines, want 2: %v", len(rejects), rejects)
	}
	if rejects[0]["task_id"] == rejects[1]["task_id"] || rejects[0]["component_id"] == rejects[1]["component_id"] {
		t.Errorf("the two reject lines name the same task or instance: %v", rejects)
	}
}

func TestRun_RejectUnschedulable_RejectsWhatACustomSchedulerLeavesUnplaced(t *testing.T) {
	w := &fakeRecordWriter{}
	scenario := WithScenario("test", 1, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("2", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("fits", "1", 0, time.Second), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("toobig", "4", 0, time.Hour), 0)
	}, testIdentity(), definition.CustomSchedulerSpec{New: newFirstFitScheduler},
		definition.WithUnschedulablePolicy(definition.RejectUnschedulable))
	if code := runScenarioExitCode(t, w, scenario); code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	lines := w.linesCopy()

	if got := len(findTransitions(lines, "reject", "")); got != 1 {
		t.Errorf("got %d reject lines, want 1", got)
	}
	if got := len(findTransitions(lines, "complete", "")); got != 1 {
		t.Errorf("got %d complete lines, want 1 (the Pod that fit)", got)
	}
}

func TestNew_RefusesToRejectUnschedulablePodsInExternalMode(t *testing.T) {
	cfg := WithConfig(testUserID, "/nonexistent/kubeconfig", "/registry", "http://127.0.0.1:2379", true, slog.LevelError)
	eval, err := New(
		cfg,
		WithMetricStores(),
		WithScenario("test", 1, func(chan<- definition.Event) {}, testIdentity(), definition.KubeSchedulerSpec{},
			definition.WithUnschedulablePolicy(definition.RejectUnschedulable)),
	)
	if !errors.Is(err, ErrRejectInExternalMode) {
		t.Errorf("evaluator.New returned (%v, %v), want an error matching ErrRejectInExternalMode", eval, err)
	}
}

func TestRun_RejectUnschedulable_RejectsAPodThatArrivesLaterAndCannotBePlaced(t *testing.T) {
	lines := runWithPolicy(t, definition.RejectUnschedulable, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("2", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("early", "1", 0, time.Hour), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("late", "4", 0, time.Hour), 5*time.Second)
	})

	rejects := findTransitions(lines, "reject", "")
	if len(rejects) != 1 {
		t.Fatalf("got %d reject lines, want 1: %v", len(rejects), rejects)
	}
	instance, _ := rejects[0]["component_id"].(string)
	created := findTransitions(lines, "create_task", instance)
	if len(created) == 0 {
		t.Fatalf("no create_task line for the rejected instance %s", instance)
	}
	early := findTransitions(lines, "create_task", "")[0]
	if early["component_id"] == instance {
		t.Errorf("the rejected instance %s is the one that arrived at 0 seconds and fits", instance)
	}
	if rejects[0]["time"] != created[0]["time"] || rejects[0]["time"] == early["time"] {
		t.Errorf("reject time = %v, want the arrival time of the late Pod %v (the early one arrived at %v)", rejects[0]["time"], created[0]["time"], early["time"])
	}
}

func TestRun_RejectUnschedulable_RemovesAPodWithoutAnOwnerAndRecordsNothingAboutIt(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "orphan",
			Namespace: "default",
			Annotations: map[string]string{
				definition.ExecutionDurationAnnotationKey(testUserID): time.Hour.String(),
			},
		},
		Spec: corev1.PodSpec{
			SchedulerName: "default-scheduler",
			Containers: []corev1.Container{{
				Name:  "c",
				Image: "example.com/image:1.0",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				},
			}},
		},
	}
	pod.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Pod"))

	lines := runWithPolicy(t, definition.RejectUnschedulable, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("2", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, pod, 0)
	})

	for _, op := range []string{"create_task", "reject", "delete", "recreate"} {
		if got := len(findTransitions(lines, op, "")); got != 0 {
			t.Errorf("got %d %s lines, want none: a Pod without an owner is not part of the record", got, op)
		}
	}
}
