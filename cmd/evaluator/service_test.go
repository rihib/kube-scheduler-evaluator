package evaluator

import (
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

const virtualTimeLayout = "2006-01-02T15:04:05.000000000Z07:00"

// testServiceReplicaSet is a one-Pod ReplicaSet whose Pod has no execution duration, so
// that nothing but the scenario ends it. It has a fixed name, so that the scenario can
// delete it by sending the same object again.
func testServiceReplicaSet(name string) *appsv1.ReplicaSet {
	rs := testReplicaSet(name, "1", 0, 0)
	rs.GenerateName = ""
	rs.Name = name
	delete(rs.Spec.Template.Annotations, definition.ExecutionDurationAnnotationKey(testUserID))
	return rs
}

// taskCreations returns the create_task lines that carry a task's immutable state, one
// per task.
func taskCreations(lines []map[string]any) []map[string]any {
	var out []map[string]any
	for _, l := range findTransitions(lines, "create_task", "") {
		if _, ok := l["task_immutable"]; ok {
			out = append(out, l)
		}
	}
	return out
}

func parseVirtualTime(t *testing.T, line map[string]any) time.Time {
	t.Helper()
	s, _ := line["time"].(string)
	parsed, err := time.Parse(virtualTimeLayout, s)
	if err != nil {
		t.Fatalf("the time of %v is not a virtual time: %v", line, err)
	}
	return parsed
}

// 実行時間を付けない Pod は、シナリオがその ReplicaSet を消すまで動き続け、
// 消された時刻に「完了」ではなく「削除」で終わる。
func TestRun_APodWithoutExecutionDurationRunsUntilTheScenarioDeletesIt(t *testing.T) {
	service := testServiceReplicaSet("service")
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, service, 0)
		ch <- definition.NewEvent(definition.EventTypeDelete, service.DeepCopy(), 100*time.Second)
	})

	starts := findTransitions(lines, "start", "")
	if len(starts) != 1 {
		t.Fatalf("start records = %v, want exactly one", starts)
	}
	instanceID, _ := starts[0]["component_id"].(string)
	deletes := findTransitions(lines, "delete", instanceID)
	if len(deletes) == 0 {
		t.Fatalf("no delete record for instance %s in %v", instanceID, lines)
	}
	if got := parseVirtualTime(t, deletes[0]).Sub(parseVirtualTime(t, starts[0])); got != 100*time.Second {
		t.Errorf("the instance was deleted %v after it started, want 100s", got)
	}
	if completes := findTransitions(lines, "complete", ""); len(completes) != 0 {
		t.Errorf("complete records = %v, want none: the service has no execution duration", completes)
	}
	if recreates := findTransitions(lines, "recreate", ""); len(recreates) != 0 {
		t.Errorf("recreate records = %v, want none: deleting the ReplicaSet must not bring the Pod back", recreates)
	}
}

// 実行時間を付けない Pod が、観測の終わりまで動いたまま残っても run は失敗せず、
// そのインスタンスは「動いている」のまま閉じる（完了も削除も記録されない）。
func TestRun_APodWithoutExecutionDurationMayStillBeRunningWhenTheRunEnds(t *testing.T) {
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testServiceReplicaSet("service"), 0)
	})

	starts := findTransitions(lines, "start", "")
	if len(starts) != 1 {
		t.Fatalf("start records = %v, want exactly one", starts)
	}
	instanceID, _ := starts[0]["component_id"].(string)
	for _, op := range []string{"complete", "delete", "release"} {
		if got := findTransitions(lines, op, instanceID); len(got) != 0 {
			t.Errorf("%s records of instance %s = %v, want none: it is still running", op, instanceID, got)
		}
	}
}

// 実行時間のある Pod の完了は、実行時間のない Pod が動いたまま残っていても、今までどおり待つ。
func TestRun_APodWithExecutionDurationStillCompletesBesideAServiceThatKeepsRunning(t *testing.T) {
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testServiceReplicaSet("service"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("job", "1", 0, 10*time.Second), 0)
	})

	if completes := findTransitions(lines, "complete", ""); len(completes) != 1 {
		t.Errorf("complete records = %v, want exactly one (the job's)", completes)
	}
}

func ownedBy(rs *appsv1.ReplicaSet, owner types.UID) *appsv1.ReplicaSet {
	rs.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       "owner-" + string(owner),
		UID:        owner,
		Controller: ptr.To(true),
	}}
	return rs
}

// 同じ持ち主の ownerReference を付けた ReplicaSet は、記録の上で 1 つのジョブになる。
// 持ち主のオブジェクトが API サーバーに無くても、ownerReference だけを読む。
func TestRun_ReplicaSetsOfTheSameOwnerShareAJobID(t *testing.T) {
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, ownedBy(testReplicaSet("worker-a", "1", 0, time.Second), "owner-uid"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, ownedBy(testReplicaSet("worker-b", "1", 0, time.Second), "owner-uid"), 0)
	})

	creates := taskCreations(lines)
	if len(creates) != 2 {
		t.Fatalf("create_task records = %v, want 2", creates)
	}
	jobIDs := make([]any, 0, 2)
	taskIDs := make([]any, 0, 2)
	for _, c := range creates {
		imm, _ := c["task_immutable"].(map[string]any)
		jobIDs = append(jobIDs, imm["job_id"])
		taskIDs = append(taskIDs, c["task_id"])
	}
	for i, id := range jobIDs {
		if id != "owner-uid" {
			t.Errorf("job_id of task %d = %v, want the owner's uid owner-uid", i, id)
		}
	}
	if taskIDs[0] == taskIDs[1] {
		t.Errorf("both tasks have the task_id %v, want different ones", taskIDs[0])
	}
}

// 持ち主の無い ReplicaSet は、その uid がジョブの id になる。シナリオが付けた uid は保たれる。
func TestRun_AReplicaSetWithoutAnOwnerIsItsOwnJob(t *testing.T) {
	rs := testReplicaSet("alone", "1", 0, time.Second)
	rs.UID = "scenario-chosen-uid"
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})

	creates := taskCreations(lines)
	if len(creates) != 1 {
		t.Fatalf("create_task records = %v, want 1", creates)
	}
	imm, _ := creates[0]["task_immutable"].(map[string]any)
	if imm["job_id"] != "scenario-chosen-uid" || creates[0]["task_id"] != "scenario-chosen-uid" {
		t.Errorf("job_id = %v, task_id = %v, want both the ReplicaSet's uid scenario-chosen-uid", imm["job_id"], creates[0]["task_id"])
	}
}

// 持ち主が controller でない ownerReference しか持たない ReplicaSet は、持ち主のいない ReplicaSet として読む。
func TestRun_AReplicaSetWhoseOwnerIsNotAControllerIsItsOwnJob(t *testing.T) {
	rs := ownedBy(testReplicaSet("alone", "1", 0, time.Second), "owner-uid")
	rs.OwnerReferences[0].Controller = ptr.To(false)
	rs.UID = "own-uid"
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})

	creates := taskCreations(lines)
	if len(creates) != 1 {
		t.Fatalf("create_task records = %v, want 1", creates)
	}
	if imm, _ := creates[0]["task_immutable"].(map[string]any); imm["job_id"] != "own-uid" {
		t.Errorf("job_id = %v, want the ReplicaSet's own uid own-uid", imm["job_id"])
	}
}
