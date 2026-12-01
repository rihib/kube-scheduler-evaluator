package evaluator

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	evresource "github.com/pfnet/kube-scheduler-evaluator/internal/resource"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// firstFitScheduler is a definition.Scheduler that places every pending Pod it can, on
// the first node (in name order) that definition.Apply accepts, choosing for a Pod that
// asks for devices the lowest-numbered keys with enough free share. It is deterministic
// and holds no state of its own, so the same value can be reused across calls within a
// run. It knows the annotation adapter's detail (a list of shares) and keys ("gpu-<n>").
type firstFitScheduler struct{}

func newFirstFitScheduler() (definition.Scheduler, error) { return firstFitScheduler{}, nil }

func (firstFitScheduler) Schedule(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	var out []definition.Decision
	state := s
	for _, p := range s.Pending {
		for _, n := range state.Nodes {
			allocation, ok := chooseDevices(n, p)
			if !ok {
				continue
			}
			bind := definition.Bind{Pod: p.Key, Node: n.Name, Allocation: allocation}
			next, err := definition.Apply(state, bind)
			if err != nil {
				continue
			}
			state = next
			out = append(out, bind)
			break
		}
	}
	return out, nil
}

// chooseDevices picks, for each share p's "gpu" request detail lists, the lowest-numbered
// "gpu-<n>" key of n with at least that much free. It returns ok=false if n cannot
// supply them.
func chooseDevices(n definition.Node, p definition.PendingPod) (definition.Resources, bool) {
	detail, asks := p.Details["gpu"]
	if !asks {
		return definition.Resources{}, true
	}
	var shares []string
	if err := detail.Decode(&shares); err != nil {
		return definition.Resources{}, false
	}
	free := n.Free.Map()
	chosen := map[string]int64{}
	for _, share := range shares {
		want, err := strconv.ParseInt(share, 10, 64)
		if err != nil {
			return definition.Resources{}, false
		}
		picked := false
		for _, name := range n.Free.Names() {
			if !strings.HasPrefix(name, "gpu-") || free[name] < want {
				continue
			}
			free[name] -= want
			chosen[name] += want
			picked = true
			break
		}
		if !picked {
			return definition.Resources{}, false
		}
	}
	return definition.NewResources(chosen), true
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
	rs.Spec.Template.Annotations[evresource.MilliAnnotationKey] = milli
	if count != "" {
		rs.Spec.Template.Annotations[evresource.CountAnnotationKey] = count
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
	scenario := WithScenario("test", iteration, generator, testIdentity(), definition.CustomSchedulerSpec{New: newScheduler})
	return runScenarioExitCode(t, w, scenario)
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
// (units/U04.md "gpu-index は、Binding の annotation に入れ"): the record must carry the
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
// units/U04.md "返された決定は...1 つでも通らなければ、何も反映せず、実行を失敗させる":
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

// TestRun_CustomScheduler_FailsOnAPodWithAConstraintBetweenPods covers a Pod with a
// constraint between Pods (an inter-pod anti-affinity, a topology spread constraint)
// failing the run before the scheduler is ever asked to place anything, rather than being
// placed as if it had no constraint.
func TestRun_CustomScheduler_FailsOnAPodWithAConstraintBetweenPods(t *testing.T) {
	constraints := map[string]func(*corev1.PodSpec){
		"inter-pod anti-affinity": func(spec *corev1.PodSpec) {
			spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey:   "kubernetes.io/hostname",
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
				}},
			}}
		},
		"topology spread constraint": func(spec *corev1.PodSpec) {
			spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{
				MaxSkew:           1,
				TopologyKey:       "zone",
				WhenUnsatisfiable: corev1.DoNotSchedule,
				LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
			}}
		},
	}
	for name, constrain := range constraints {
		t.Run(name, func(t *testing.T) {
			asked := false
			newScheduler := func() (definition.Scheduler, error) {
				return schedulerFunc(func(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
					if len(s.Pending) > 0 {
						asked = true
					}
					return nil, nil
				}), nil
			}
			w := &fakeRecordWriter{}
			code := runCustomSchedulerEvaluatorExitCode(t, w, 1, newScheduler, func(ch chan<- definition.Event) {
				rs := testReplicaSet("constrained", "1", 0, 10*time.Second)
				constrain(&rs.Spec.Template.Spec)
				ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
				ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
			})
			if code == 0 {
				t.Errorf("evaluator.Run: exit code 0, want non-zero for a Pod with a %s, which this scheduler port does not support", name)
			}
			if asked {
				t.Errorf("Schedule was called although a pending Pod has a constraint the port does not support")
			}
		})
	}
}

// schedulerFunc is a definition.Scheduler made of one function.
type schedulerFunc func(context.Context, definition.ClusterState) ([]definition.Decision, error)

func (f schedulerFunc) Schedule(ctx context.Context, s definition.ClusterState) ([]definition.Decision, error) {
	return f(ctx, s)
}

// TestRun_CustomScheduler_CreatesANewSchedulerPerRun covers units/U04.md "実行ごとに呼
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
// units/U04.md "置けない Pod は、待機のまま残る": on a node with room for only one of two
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

// pendingPodNamed returns the PendingPod of s.Pending whose name has the given prefix
// (a ReplicaSet-owned Pod's generated name always starts with "<namePrefix>-"), or
// ok=false if none does.
func pendingPodNamed(s definition.ClusterState, prefix string) (definition.PendingPod, bool) {
	for _, p := range s.Pending {
		if strings.HasPrefix(p.Key.Name, prefix) {
			return p, true
		}
	}
	return definition.PendingPod{}, false
}

// mixedValidityScheduler waits until both goodPrefix's and badPrefix's Pod are pending,
// then returns one call binding goodPrefix's Pod correctly to node and badPrefix's Pod
// to a node that does not exist — a single Schedule call mixing one valid and one
// invalid decision (units/U04.md "返された決定は...1 つでも通らなければ、何も反映せ
// ず、実行を失敗させる").
type mixedValidityScheduler struct{ node, goodPrefix, badPrefix string }

func newMixedValidityScheduler(node, goodPrefix, badPrefix string) func() (definition.Scheduler, error) {
	return func() (definition.Scheduler, error) {
		return mixedValidityScheduler{node: node, goodPrefix: goodPrefix, badPrefix: badPrefix}, nil
	}
}

func (s mixedValidityScheduler) Schedule(_ context.Context, state definition.ClusterState) ([]definition.Decision, error) {
	good, hasGood := pendingPodNamed(state, s.goodPrefix)
	bad, hasBad := pendingPodNamed(state, s.badPrefix)
	if !hasGood || !hasBad {
		return nil, nil
	}
	return []definition.Decision{
		definition.Bind{Pod: good.Key, Node: s.node},
		definition.Bind{Pod: bad.Key, Node: "no-such-node"},
	}, nil
}

// TestRun_CustomScheduler_FailsWithoutReflectingAnythingWhenOneOfSeveralDecisionsIsInvalid
// covers units/U04.md "1 つでも通らなければ、何も反映せず、実行を失敗させる" for a call
// that mixes a valid decision with an invalid one: the valid one must not be reflected
// either, unlike a partial-apply implementation that would have bound the good Pod
// before discovering the bad one.
func TestRun_CustomScheduler_FailsWithoutReflectingAnythingWhenOneOfSeveralDecisionsIsInvalid(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 1, newMixedValidityScheduler("mixed-validity-node", "good-", "bad-"), func(ch chan<- definition.Event) {
		node := testNode("4", "8Gi")
		node.Name = "mixed-validity-node"
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("good", "1", 0, time.Hour), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("bad", "1", 0, time.Hour), time.Second)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when one of several decisions in a call is invalid")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none: the valid decision must not be reflected either", len(assigned))
	}
}

// doubleBookScheduler waits until a Pod is pending for every one of names, then returns
// one Bind per name, all to the same node, in the same call — testing that validation
// checks the decisions of one call cumulatively (against each other), not each one only
// against the original snapshot.
type doubleBookScheduler struct {
	node  string
	names []string
}

func newDoubleBookScheduler(node string, names ...string) func() (definition.Scheduler, error) {
	return func() (definition.Scheduler, error) {
		return doubleBookScheduler{node: node, names: names}, nil
	}
}

func (s doubleBookScheduler) Schedule(_ context.Context, state definition.ClusterState) ([]definition.Decision, error) {
	keys := make([]definition.PodKey, 0, len(s.names))
	for _, name := range s.names {
		p, ok := pendingPodNamed(state, name)
		if !ok {
			return nil, nil
		}
		keys = append(keys, p.Key)
	}
	out := make([]definition.Decision, len(keys))
	for i, k := range keys {
		out[i] = definition.Bind{Pod: k, Node: s.node}
	}
	return out, nil
}

// TestRun_CustomScheduler_FailsWhenTwoDecisionsInTheSameCallOverbookTheSameNode covers
// the same "検証" decision, but for two decisions that are each individually plausible
// against the original snapshot and only conflict with each other: a node with room for
// only one of two 1-CPU Pods, bound by both in the same call. If validation checked each
// decision only against the original snapshot (not cumulatively against each other), both
// would incorrectly pass.
func TestRun_CustomScheduler_FailsWhenTwoDecisionsInTheSameCallOverbookTheSameNode(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 1, newDoubleBookScheduler("overbooked-node", "first-", "second-"), func(ch chan<- definition.Event) {
		node := testNode("1", "8Gi")
		node.Name = "overbooked-node"
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("first", "1", 0, time.Hour), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("second", "1", 0, time.Hour), time.Second)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when two decisions in the same call overbook the same node")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none", len(assigned))
	}
}

// forcedBindScheduler always binds the first pending Pod to node, without regard for
// whether it fits — standing in for a buggy scheduler that places a Pod on a node that
// exists but does not have enough free resources (as opposed to invalidNodeScheduler's
// node that does not exist at all).
type forcedBindScheduler struct{ node string }

func newForcedBindScheduler(node string) func() (definition.Scheduler, error) {
	return func() (definition.Scheduler, error) {
		return forcedBindScheduler{node: node}, nil
	}
}

func (s forcedBindScheduler) Schedule(_ context.Context, state definition.ClusterState) ([]definition.Decision, error) {
	if len(state.Pending) == 0 {
		return nil, nil
	}
	return []definition.Decision{definition.Bind{Pod: state.Pending[0].Key, Node: s.node}}, nil
}

// TestRun_CustomScheduler_FailsWhenADecisionDoesNotFitOnAnExistingNode covers
// Node.Place's failure path reached through the custom scheduler: a Pod bound to a node
// that exists but does not have enough free CPU, as opposed to
// TestRun_CustomScheduler_FailsWithoutReflectingAnInvalidDecision's node that does not
// exist at all.
func TestRun_CustomScheduler_FailsWhenADecisionDoesNotFitOnAnExistingNode(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 1, newForcedBindScheduler("too-small-node"), func(ch chan<- definition.Event) {
		node := testNode("1", "8Gi")
		node.Name = "too-small-node"
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("oversized", "4", 0, time.Hour), 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when a decision does not fit on a node that exists")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none", len(assigned))
	}
}

// capturingScheduler records every ClusterState it is handed, then places Pods the same
// way firstFitScheduler does (so that the run it is used in still succeeds and
// completions actually happen).
type capturingScheduler struct {
	states *[]definition.ClusterState
}

func (s *capturingScheduler) Schedule(ctx context.Context, state definition.ClusterState) ([]definition.Decision, error) {
	*s.states = append(*s.states, state)
	return firstFitScheduler{}.Schedule(ctx, state)
}

// nodeNamed returns the Node of s.Nodes with the given name, or ok=false if none has it.
func nodeNamed(s definition.ClusterState, name string) (definition.Node, bool) {
	for _, n := range s.Nodes {
		if n.Name == name {
			return n, true
		}
	}
	return definition.Node{}, false
}

// TestRun_CustomScheduler_ClusterStateCarriesNodeGPUCapacity covers units/U04.md
// ClusterState.Node.Capacity.GPUMilli carrying the node's whole GPU capacity, which stays
// the same as Pods are placed, as opposed to its free GPU milli (Free.GPUMilli) or 0: a
// Scheduler that sizes a Pod against the node's capacity (as Tetris does) would otherwise
// be handed a capacity that shrinks under it, or none at all.
func TestRun_CustomScheduler_ClusterStateCarriesNodeGPUCapacity(t *testing.T) {
	var states []definition.ClusterState
	newScheduler := func() (definition.Scheduler, error) {
		return &capturingScheduler{states: &states}, nil
	}
	const nodeName = "gpu-capacity-node"
	runCustomSchedulerEvaluator(t, newScheduler, func(ch chan<- definition.Event) {
		node := testGPUNode("4", "8Gi", 2)
		node.Name = nodeName
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testGPURequestReplicaSet("first", "1", 10*time.Second, "500", ""), 0)
		// A second Pod submitted a second later, so that the scheduler is handed a
		// state while the first Pod still holds part of a GPU.
		ch <- definition.NewEvent(definition.EventTypeCreate, testGPURequestReplicaSet("second", "1", time.Second, "500", ""), time.Second)
	})

	// The state in which the second Pod is pending is a state in which the first one is
	// already placed, so the node's free GPU milli there is below its capacity.
	var node definition.Node
	found := false
	for _, s := range states {
		if _, ok := pendingPodNamed(s, "second-"); !ok {
			continue
		}
		if node, found = nodeNamed(s, nodeName); found {
			break
		}
	}
	if !found {
		t.Fatalf("the node never appeared in a ClusterState in which the second pod was pending")
	}
	if got := node.Capacity.Get("gpu-0") + node.Capacity.Get("gpu-1"); got != 2000 {
		t.Errorf("ClusterState.Nodes[].Capacity of the device keys = %d, want 2000 (2 devices of 1000 each)", got)
	}
	if got := node.Free.Get("gpu-0") + node.Free.Get("gpu-1"); got != 1500 {
		t.Errorf("ClusterState.Nodes[].Free of the device keys = %d, want 1500 (2000 less the 500 the first pod holds)", got)
	}
}

// TestRun_CustomScheduler_ClusterStateCarriesCorrectPendingAndCompletedValues covers
// units/U04.md ClusterState's Pending[].Request and Completed[] actually carrying
// correct values, not just existing: a Scheduler that depended on them (as Tetris does)
// would receive wrong data silently otherwise.
func TestRun_CustomScheduler_ClusterStateCarriesCorrectPendingAndCompletedValues(t *testing.T) {
	var states []definition.ClusterState
	newScheduler := func() (definition.Scheduler, error) {
		return &capturingScheduler{states: &states}, nil
	}
	runCustomSchedulerEvaluator(t, newScheduler, func(ch chan<- definition.Event) {
		node := testNode("1", "8Gi")
		node.Name = "capture-node"
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("first", "1", 0, time.Second), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("second", "1", 0, time.Second), 0)
	})

	var pending definition.PendingPod
	foundPending := false
	for _, s := range states {
		if p, ok := pendingPodNamed(s, "second-"); ok {
			pending = p
			foundPending = true
			break
		}
	}
	if !foundPending {
		t.Fatalf("the second pod never appeared in ClusterState.Pending")
	}
	if got := pending.Request.Get("cpu"); got != 1000 {
		t.Errorf("ClusterState.Pending[].Request cpu = %d, want 1000 (1 CPU)", got)
	}

	var completed definition.CompletedPod
	foundCompleted := false
	for _, s := range states {
		if len(s.Completed) > 0 {
			completed = s.Completed[0]
			foundCompleted = true
			break
		}
	}
	if !foundCompleted {
		t.Fatalf("ClusterState.Completed never carried an entry")
	}
	if got := completed.Request.Get("cpu"); got != 1000 {
		t.Errorf("ClusterState.Completed[0].Request cpu = %d, want 1000 (1 CPU)", got)
	}
	if got := completed.FinishedAt.Sub(completed.StartedAt); got != time.Second {
		t.Errorf("ClusterState.Completed[0].FinishedAt - StartedAt = %v, want 1s (the Pod's execution duration)", got)
	}
}
