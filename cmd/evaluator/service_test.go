package evaluator

import (
	"context"
	"log/slog"
	"maps"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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

func namedReplicaSet(name string) *appsv1.ReplicaSet {
	rs := testReplicaSet(name, "1", 0, time.Second)
	rs.GenerateName, rs.Name = "", name
	return rs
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
		if id != "default/owner-owner-uid" {
			t.Errorf("job_id of task %d = %v, want the namespace and the owner's name default/owner-owner-uid", i, id)
		}
	}
	if taskIDs[0] == taskIDs[1] {
		t.Errorf("both tasks have the task_id %v, want different ones", taskIDs[0])
	}
}

// 持ち主の無い ReplicaSet は、その namespace と名前がジョブの id になる。
func TestRun_AReplicaSetWithoutAnOwnerIsItsOwnJob(t *testing.T) {
	rs := namedReplicaSet("alone")
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})

	creates := taskCreations(lines)
	if len(creates) != 1 {
		t.Fatalf("create_task records = %v, want 1", creates)
	}
	imm, _ := creates[0]["task_immutable"].(map[string]any)
	if imm["job_id"] != "default/alone" || creates[0]["task_id"] != "default/alone" {
		t.Errorf("job_id = %v, task_id = %v, want both default/alone", imm["job_id"], creates[0]["task_id"])
	}
}

// 持ち主が controller でない ownerReference しか持たない ReplicaSet は、持ち主のいない ReplicaSet として読む。
func TestRun_AReplicaSetWhoseOwnerIsNotAControllerIsItsOwnJob(t *testing.T) {
	rs := ownedBy(namedReplicaSet("alone"), "owner-uid")
	rs.OwnerReferences[0].Controller = ptr.To(false)
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})

	creates := taskCreations(lines)
	if len(creates) != 1 {
		t.Fatalf("create_task records = %v, want 1", creates)
	}
	if imm, _ := creates[0]["task_immutable"].(map[string]any); imm["job_id"] != "default/alone" {
		t.Errorf("job_id = %v, want the ReplicaSet's own default/alone", imm["job_id"])
	}
}

// 名前の同じ持ち主でも、namespace が違えば別のジョブになる。持ち主の uid は見ない。
func TestRun_OwnersOfTheSameNameInDifferentNamespacesAreDifferentJobs(t *testing.T) {
	a, b := ownedBy(namedReplicaSet("worker"), "owner-uid"), ownedBy(namedReplicaSet("worker"), "owner-uid")
	a.Namespace, b.Namespace = "team-a", "team-b"
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, a, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, b, 0)
	})

	got := map[any]any{}
	for _, c := range taskCreations(lines) {
		imm, _ := c["task_immutable"].(map[string]any)
		got[c["task_id"]] = imm["job_id"]
	}
	want := map[any]any{"team-a/worker": "team-a/owner-owner-uid", "team-b/worker": "team-b/owner-owner-uid"}
	if !maps.Equal(got, want) {
		t.Errorf("job_id by task_id = %v, want %v", got, want)
	}
}

// 記録の id が別のタスクかジョブと重なる入力では、記録から 2 つを見分けられないので、run は失敗する。
func TestRun_FailsWhenTwoTasksOrJobsWouldShareAnID(t *testing.T) {
	ownedByOwner := func(name string, uid types.UID) *appsv1.ReplicaSet {
		rs := ownedBy(namedReplicaSet(name), uid)
		rs.OwnerReferences[0].Name = "owner"
		return rs
	}
	tests := map[string][]definition.Event{
		"a ReplicaSet reuses the name of a deleted one": {
			definition.NewEvent(definition.EventTypeCreate, testServiceReplicaSet("again"), 0),
			definition.NewEvent(definition.EventTypeDelete, testServiceReplicaSet("again"), 10*time.Second),
			definition.NewEvent(definition.EventTypeCreate, testServiceReplicaSet("again"), 10*time.Second),
		},
		"two owners have the same name": {
			definition.NewEvent(definition.EventTypeCreate, ownedByOwner("worker-a", "uid-1"), 0),
			definition.NewEvent(definition.EventTypeCreate, ownedByOwner("worker-b", "uid-2"), 0),
		},
		"a ReplicaSet without an owner has the name of another's owner": {
			definition.NewEvent(definition.EventTypeCreate, ownedByOwner("worker-a", "uid-1"), 0),
			definition.NewEvent(definition.EventTypeCreate, namedReplicaSet("owner"), 0),
		},
	}
	for name, events := range tests {
		t.Run(name, func(t *testing.T) {
			code := runEvaluatorExitCode(t, &fakeRecordWriter{}, 1, func(ch chan<- definition.Event) {
				ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
				for _, e := range events {
					ch <- e
				}
			})
			if code == 0 {
				t.Errorf("evaluator.Run: exit code 0, want a failure")
			}
		})
	}
}

// 載せる余地が無いノードで Pending のまま終わる、実行時間の無い Pod があっても、run は失敗しない。
func TestRun_APodWithoutExecutionDurationMayStayPendingWhenTheRunEnds(t *testing.T) {
	tooBig := testServiceReplicaSet("too-big")
	tooBig.Spec.Template.Spec.Containers[0].Resources.Requests["cpu"] = resource.MustParse("8")
	tooBig.Spec.Template.Spec.Containers[0].Resources.Limits["cpu"] = resource.MustParse("8")
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, tooBig, 0)
	})

	for _, op := range []string{"start", "complete", "delete"} {
		if got := findTransitions(lines, op, ""); len(got) != 0 {
			t.Errorf("%s records = %v, want none: the Pod was never placed", op, got)
		}
	}
}

// 実行時間のある Pod が置かれないまま終わりのイベントに着いたら、run は失敗する。
// 終わりのイベントでの再試行は長く待つので、待つ間に ctx が切れて失敗しても、
// 失敗になること（成功しないこと）は確かめられる。
func TestRun_FailsWhenAPodWithExecutionDurationIsStillThereAtTheEnd(t *testing.T) {
	tooBig := testReplicaSet("too-big", "8", 0, time.Minute)
	w := &fakeRecordWriter{}
	scenario := WithScenario("test", 1, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, tooBig, 0)
	}, testIdentity(), definition.KubeSchedulerSpec{})
	cfg := WithConfig(testUserID, "", "", "", false, slog.LevelError, fakeRecordOptions(w)...)
	eval, err := New(cfg, WithMetricStores(), scenario)
	if err != nil {
		t.Fatalf("evaluator.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if code := eval.Run(ctx); code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want a failure: a Pod with an execution duration was never placed")
	}
}

// ReplicaSet を消すと、その ReplicaSet の Pod だけが消え、同じ名前空間のほかのサービスは動き続ける。
func TestRun_DeletingAReplicaSetDeletesOnlyItsOwnPods(t *testing.T) {
	gone, kept := testServiceReplicaSet("gone"), testServiceReplicaSet("kept")
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, gone, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, kept, 0)
		ch <- definition.NewEvent(definition.EventTypeDelete, gone.DeepCopy(), 10*time.Second)
	})

	deletes := findTransitions(lines, "delete", "")
	if len(deletes) == 0 {
		t.Fatalf("no delete record in %v", lines)
	}
	for _, d := range deletes {
		if d["task_id"] != "default/gone" {
			t.Errorf("delete record %v, want only the deleted ReplicaSet's task default/gone", d)
		}
	}
}

// すでに無い ReplicaSet を消すイベントは、失敗にならない。
func TestRun_DeletingAReplicaSetThatIsAlreadyGoneIsNotAnError(t *testing.T) {
	service := testServiceReplicaSet("service")
	runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, service, 0)
		ch <- definition.NewEvent(definition.EventTypeDelete, service.DeepCopy(), 10*time.Second)
		ch <- definition.NewEvent(definition.EventTypeDelete, service.DeepCopy(), 10*time.Second)
	})
}
