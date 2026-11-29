package evaluator

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/internal/cluster/pod"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
)

// firstFitScheduler is a definition.Scheduler (units/U04.md) that places every pending
// Pod it can, on the first node (in name order) with enough free resources, choosing the
// lowest-numbered GPUs with enough free share. It is deterministic and holds no state of
// its own, so the same value can be reused across calls within a run.
type firstFitScheduler struct{}

func newFirstFitScheduler() (definition.Scheduler, error) { return firstFitScheduler{}, nil }

func (firstFitScheduler) Schedule(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	nodes := make(map[string]definition.Node, len(s.Nodes))
	for _, n := range s.Nodes {
		nodes[n.Name] = n
	}
	var out []definition.Decision
	for _, p := range s.Pending {
		for _, n := range s.Nodes {
			node := nodes[n.Name]
			gpuIndexes, ok := chooseGPUs(node, p.Request)
			if !ok {
				continue
			}
			placed, err := node.Place(p.Request, gpuIndexes)
			if err != nil {
				continue
			}
			nodes[n.Name] = placed
			out = append(out, definition.Bind{Pod: p.Key, Node: n.Name, GPUIndexes: gpuIndexes})
			break
		}
	}
	return out, nil
}

// chooseGPUs picks r.GPUCount distinct GPUs of n, in index order, each with at least
// r.GPUMilli free. It returns ok=false if n cannot supply that many.
func chooseGPUs(n definition.Node, r definition.Request) ([]int, bool) {
	if r.GPUCount == 0 {
		return nil, true
	}
	chosen := make([]int, 0, r.GPUCount)
	for _, g := range n.GPUs {
		if g.FreeMilli >= r.GPUMilli {
			chosen = append(chosen, g.Index)
		}
		if len(chosen) == r.GPUCount {
			return chosen, true
		}
	}
	return nil, false
}

// invalidNodeScheduler is a definition.Scheduler that, whenever a Pod is pending, binds
// it to a node name that does not exist. It stands in for a buggy scheduler
// (units/U04.md "スケジューラが誤った決定を返したとき").
type invalidNodeScheduler struct{}

func newInvalidNodeScheduler() (definition.Scheduler, error) { return invalidNodeScheduler{}, nil }

func (invalidNodeScheduler) Schedule(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	if len(s.Pending) == 0 {
		return nil, nil
	}
	return []definition.Decision{definition.Bind{Pod: s.Pending[0].Key, Node: "no-such-node"}}, nil
}

// testGPURequestReplicaSet is testReplicaSet with only the request-side GPU annotations
// (MilliAnnotationKey, and CountAnnotationKey when count != ""), not IndexAnnotationKey:
// a Pod that still needs a scheduler to decide where its GPU share goes, unlike
// testGPUReplicaSet (cmd/evaluator/evaluator_test.go), which already carries the result
// of that decision.
func testGPURequestReplicaSet(namePrefix, podCPU string, executionDuration time.Duration, milli, count string) *appsv1.ReplicaSet {
	rs := testReplicaSet(namePrefix, podCPU, 0, executionDuration)
	rs.Spec.Template.Annotations[pod.MilliAnnotationKey] = milli
	if count != "" {
		rs.Spec.Template.Annotations[pod.CountAnnotationKey] = count
	}
	return rs
}

// runCustomSchedulerEvaluatorExitCode runs the scenario with newScheduler instead of
// kube-scheduler (units/U04.md), returning the exit code of the run.
func runCustomSchedulerEvaluatorExitCode(
	t *testing.T, w *fakeRecordWriter, iteration int,
	newScheduler func() (definition.Scheduler, error),
	generator func(chan<- definition.Event),
) int {
	t.Helper()
	cfg := WithConfig(testUserID, "", "", "", false, slog.LevelError, fakeRecordOptions(w)...)
	eval, err := New(
		cfg,
		WithMetricStores(),
		WithCustomSchedulerScenario("test", iteration, generator, newScheduler, testIdentity()),
	)
	if err != nil {
		t.Fatalf("evaluator.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return eval.Run(ctx)
}

// runCustomSchedulerEvaluator runs the scenario once with newScheduler and returns the
// lines of the record it wrote.
func runCustomSchedulerEvaluator(
	t *testing.T, newScheduler func() (definition.Scheduler, error),
	generator func(chan<- definition.Event),
) []map[string]any {
	t.Helper()
	w := &fakeRecordWriter{}
	if code := runCustomSchedulerEvaluatorExitCode(t, w, 1, newScheduler, generator); code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	return w.linesCopy()
}

// TestRun_CustomScheduler_RecordsSchedulerKindAsCustom covers the record's header
// (units/U04.md "記録の先頭に、どちらで動かしたか（scheduler.kind）が書かれる"): a run
// with the new entry point must record "custom", not "kube-scheduler".
func TestRun_CustomScheduler_RecordsSchedulerKindAsCustom(t *testing.T) {
	lines := runCustomSchedulerEvaluator(t, newFirstFitScheduler, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
	})
	header := lines[0]
	scheduler, ok := header["scheduler"].(map[string]any)
	if !ok {
		t.Fatalf("header has no scheduler section: %v", header)
	}
	if got := scheduler["kind"]; got != "custom" {
		t.Errorf("header.scheduler.kind = %v, want custom", got)
	}
}

// TestRun_KubeScheduler_RecordsSchedulerKindAsKubeScheduler covers the other half of the
// same header field: a run with kube-scheduler must record "kube-scheduler".
func TestRun_KubeScheduler_RecordsSchedulerKindAsKubeScheduler(t *testing.T) {
	lines := runEvaluator(t, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
	})
	header := lines[0]
	scheduler, ok := header["scheduler"].(map[string]any)
	if !ok {
		t.Fatalf("header has no scheduler section: %v", header)
	}
	if got := scheduler["kind"]; got != "kube-scheduler" {
		t.Errorf("header.scheduler.kind = %v, want kube-scheduler", got)
	}
}

// TestRun_CustomScheduler_NormalLifecycle covers a Pod placed by the custom scheduler
// going through the same transitions as the kube-scheduler path
// (TestRun_NormalLifecycle): create_task -> assign_node -> start -> complete -> release.
func TestRun_CustomScheduler_NormalLifecycle(t *testing.T) {
	lines := runCustomSchedulerEvaluator(t, newFirstFitScheduler, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("job", "1", 0, 10*time.Second), 0)
	})

	createRecords := findTransitions(lines, "create_task", "")
	if len(createRecords) == 0 {
		t.Fatalf("no create_task record found")
	}
	instanceID, _ := createRecords[0]["component_id"].(string)
	if instanceID == "" {
		t.Fatalf("create_task record has no component_id: %v", createRecords[0])
	}

	assignRecords := findTransitions(lines, "assign_node", instanceID)
	startRecords := findTransitions(lines, "start", instanceID)
	completeRecords := findTransitions(lines, "complete", instanceID)
	releaseRecords := findTransitionsByStateKey(lines, "release", instanceID)
	for name, recs := range map[string][]map[string]any{
		"assign_node": assignRecords, "start": startRecords,
		"complete": completeRecords, "release": releaseRecords,
	} {
		if len(recs) == 0 {
			t.Fatalf("no %s record found for instance %s", name, instanceID)
		}
	}

	seqOf := func(r map[string]any) float64 { return mustFloat(t, r["seq"], "seq") }
	if !(seqOf(createRecords[0]) < seqOf(assignRecords[0]) &&
		seqOf(assignRecords[0]) < seqOf(startRecords[0]) &&
		seqOf(startRecords[0]) < seqOf(completeRecords[0]) &&
		seqOf(completeRecords[0]) <= seqOf(releaseRecords[0])) {
		t.Errorf("records are not in the expected order: create=%v assign=%v start=%v complete=%v release=%v",
			createRecords[0]["seq"], assignRecords[0]["seq"], startRecords[0]["seq"], completeRecords[0]["seq"], releaseRecords[0]["seq"])
	}
}

// TestRun_CustomScheduler_RecordsPerGPUAllocatedResource covers the custom scheduler
// path placing a Pod on a fraction of one GPU, and writing gpu-index itself
// (decisions.md "gpu-index は、Binding の annotation に入れ"): the record must carry the
// same per-GPU allocated_resource as the kube-scheduler path does
// (TestRun_RecordsPerGPUAllocatedResource).
func TestRun_CustomScheduler_RecordsPerGPUAllocatedResource(t *testing.T) {
	lines := runCustomSchedulerEvaluator(t, newFirstFitScheduler, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testGPUNode("4", "8Gi", 1), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testGPURequestReplicaSet("gpu-share", "1", 10*time.Second, "500", ""), 0)
	})

	after := assignNodeAllocatedResourceAfterOf(t, lines)
	if after["cpu"] != "1" {
		t.Errorf("assign_node allocated_resource.cpu = %v, want 1", after["cpu"])
	}
	if after["gpu-0"] != "500" {
		t.Errorf("assign_node allocated_resource.gpu-0 = %v, want 500", after["gpu-0"])
	}
}

// TestRun_CustomScheduler_FailsWithoutReflectingAnInvalidDecision covers
// decisions.md "返された決定は...1 つでも通らなければ、何も反映せず、実行を失敗させる":
// a scheduler that binds a Pod to a node that does not exist must fail the run, and
// leave no assign_node record for that Pod.
func TestRun_CustomScheduler_FailsWithoutReflectingAnInvalidDecision(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 1, newInvalidNodeScheduler, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("job", "1", 0, 10*time.Second), 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when the scheduler returns an invalid decision")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none: an invalid decision must reflect nothing", len(assigned))
	}
}

// TestRun_CustomScheduler_FailsOnAPodWithAnUnsupportedConstraint covers
// decisions.md "扱わない資源や制約（nodeSelector など）を持つ Pod があれば、呼ぶ前にエ
// ラーにする": a Pod with a nodeSelector must fail the run before the scheduler is ever
// asked to place anything, rather than being placed as if it had no constraint.
func TestRun_CustomScheduler_FailsOnAPodWithAnUnsupportedConstraint(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 1, newFirstFitScheduler, func(ch chan<- definition.Event) {
		rs := testReplicaSet("constrained", "1", 0, 10*time.Second)
		rs.Spec.Template.Spec.NodeSelector = map[string]string{"zone": "a"}
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero for a Pod with a nodeSelector, which this scheduler port does not support")
	}
}

// TestRun_CustomScheduler_CreatesANewSchedulerPerRun covers decisions.md "実行ごとに呼
// んで作り直すので、前の実行の状態は残らない": newScheduler must be called once for each
// of the scenario's iterations, not once for the whole evaluator run.
func TestRun_CustomScheduler_CreatesANewSchedulerPerRun(t *testing.T) {
	newCalls := 0
	newScheduler := func() (definition.Scheduler, error) {
		newCalls++
		return firstFitScheduler{}, nil
	}
	const nodeName = "custom-scheduler-repeat-node"
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 2, newScheduler, func(ch chan<- definition.Event) {
		node := testNode("4", "8Gi")
		node.Name = nodeName
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("job", "1", 0, 10*time.Second), 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d, want 0", code)
	}
	if newCalls != 2 {
		t.Errorf("newScheduler was called %d times, want 2 (once per iteration)", newCalls)
	}
}

// TestRun_CustomScheduler_PodWithoutRoomStaysPendingUntilRoomFrees covers
// decisions.md "置けない Pod は、待機のまま残る": on a node with room for only one of two
// Pods, the second must stay pending (no assign_node yet) while the first runs, and only
// get placed once the first completes and frees the node — observable in the record as
// the second Pod's assign_node coming after the first Pod's complete.
func TestRun_CustomScheduler_PodWithoutRoomStaysPendingUntilRoomFrees(t *testing.T) {
	lines := runCustomSchedulerEvaluator(t, newFirstFitScheduler, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("1", "8Gi"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("first", "1", 0, time.Second), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("second", "1", 0, time.Second), 0)
	})

	// create_task writes two lines per task (instance_status and assigned_node,
	// record.Manager.CreateTask); task_immutable is only set on the instance_status
	// line, so filtering on it picks exactly one line per task.
	var createRecords []map[string]any
	for _, r := range findTransitions(lines, "create_task", "") {
		if imm, ok := r["task_immutable"]; ok && imm != nil {
			createRecords = append(createRecords, r)
		}
	}
	if len(createRecords) != 2 {
		t.Fatalf("got %d create_task records with task_immutable, want 2: %v", len(createRecords), createRecords)
	}
	firstID, _ := createRecords[0]["component_id"].(string)
	secondID, _ := createRecords[1]["component_id"].(string)

	firstComplete := findTransitions(lines, "complete", firstID)
	secondAssign := findTransitions(lines, "assign_node", secondID)
	if len(firstComplete) == 0 {
		t.Fatalf("no complete record for the first pod %s", firstID)
	}
	if len(secondAssign) == 0 {
		t.Fatalf("no assign_node record for the second pod %s; it must eventually be placed once the node frees up", secondID)
	}
	if mustFloat(t, firstComplete[0]["seq"], "seq") >= mustFloat(t, secondAssign[0]["seq"], "seq") {
		t.Errorf("second pod's assign_node (seq %v) did not come after the first pod's complete (seq %v): it should have stayed pending until the node freed up",
			secondAssign[0]["seq"], firstComplete[0]["seq"])
	}
}
