package evaluator

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition/adaptertest"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// laneAdapter is an adapter of an invented kind, written to look nothing like the
// annotation format evaluator used to understand: a node has numbered lanes ("lane:<i>",
// 100 each) named by its "example.com/lanes" annotation; a Pod asks for a share of one
// lane with "example.com/lane-share"; the lane it was given is written to
// "example.com/lane-taken" as "<key>=<quantity>". An allocation satisfies a request when
// it is one lane holding exactly the share.
type laneAdapter struct {
	losesAllocation bool // WriteAllocation writes nothing
}

const (
	lanesAnnotation     = "example.com/lanes"
	laneShareAnnotation = "example.com/lane-share"
	laneTakenAnnotation = "example.com/lane-taken"
)

func (laneAdapter) Kind() string             { return "lane" }
func (laneAdapter) OwnedResources() []string { return nil }

func (laneAdapter) NodeKeys(n *corev1.Node) (definition.Resources, error) {
	raw, ok := n.Annotations[lanesAnnotation]
	if !ok {
		return definition.Resources{}, nil
	}
	count, err := strconv.Atoi(raw)
	if err != nil {
		return definition.Resources{}, err
	}
	keys := map[string]int64{}
	for i := 0; i < count; i++ {
		keys[fmt.Sprintf("lane:%d", i)] = 100
	}
	return definition.NewResources(keys), nil
}

func (laneAdapter) RequestDetail(p *corev1.Pod) (definition.RequestDetail, error) {
	raw, ok := p.Annotations[laneShareAnnotation]
	if !ok {
		return definition.RequestDetail{}, nil
	}
	share, err := strconv.Atoi(raw)
	if err != nil {
		return definition.RequestDetail{}, err
	}
	return definition.NewRequestDetail(map[string]int{"share": share})
}

func (laneAdapter) Allocation(p *corev1.Pod) (definition.Resources, error) {
	return parseTaken(p.Annotations[laneTakenAnnotation])
}

func (laneAdapter) Satisfies(detail definition.RequestDetail, allocation definition.Resources) error {
	var want struct {
		Share int64 `json:"share"`
	}
	if !detail.IsZero() {
		if err := detail.Decode(&want); err != nil {
			return err
		}
	}
	names := allocation.Names()
	if want.Share == 0 {
		if len(names) != 0 {
			return fmt.Errorf("a lane was allocated to a Pod that asks for none")
		}
		return nil
	}
	if len(names) != 1 || allocation.Get(names[0]) != want.Share {
		return fmt.Errorf("the allocation %v is not one lane of %d", allocation, want.Share)
	}
	return nil
}

func (a laneAdapter) WriteAllocation(b *corev1.Binding, allocation definition.Resources) error {
	if a.losesAllocation {
		return nil
	}
	return writeTaken(b, laneTakenAnnotation, allocation)
}

// portAdapter is a second adapter, of another invented kind: a node has ports named by
// its "example.com/ports" annotation ("a,b,c" gives the keys "port-a", "port-b" and
// "port-c", 1 each); a Pod asks for a number of ports with "example.com/ports-wanted";
// the ports it was given are written to "example.com/ports-taken". It takes over the
// resource "example.com/port-count", which Kubernetes also counts.
type portAdapter struct{}

const (
	portsAnnotation       = "example.com/ports"
	portsWantedAnnotation = "example.com/ports-wanted"
	portsTakenAnnotation  = "example.com/ports-taken"
	portCountResource     = "example.com/port-count"
)

func (portAdapter) Kind() string             { return "port" }
func (portAdapter) OwnedResources() []string { return []string{portCountResource} }

func (portAdapter) NodeKeys(n *corev1.Node) (definition.Resources, error) {
	raw, ok := n.Annotations[portsAnnotation]
	if !ok {
		return definition.Resources{}, nil
	}
	keys := map[string]int64{}
	for _, name := range strings.Split(raw, ",") {
		keys["port-"+name] = 1
	}
	return definition.NewResources(keys), nil
}

func (portAdapter) RequestDetail(p *corev1.Pod) (definition.RequestDetail, error) {
	raw, ok := p.Annotations[portsWantedAnnotation]
	if !ok {
		return definition.RequestDetail{}, nil
	}
	count, err := strconv.Atoi(raw)
	if err != nil {
		return definition.RequestDetail{}, err
	}
	return definition.NewRequestDetail(count)
}

func (portAdapter) Allocation(p *corev1.Pod) (definition.Resources, error) {
	return parseTaken(p.Annotations[portsTakenAnnotation])
}

func (portAdapter) Satisfies(detail definition.RequestDetail, allocation definition.Resources) error {
	var want int
	if !detail.IsZero() {
		if err := detail.Decode(&want); err != nil {
			return err
		}
	}
	if len(allocation.Names()) != want {
		return fmt.Errorf("the allocation has %d ports, the request is for %d", len(allocation.Names()), want)
	}
	return nil
}

func (portAdapter) WriteAllocation(b *corev1.Binding, allocation definition.Resources) error {
	return writeTaken(b, portsTakenAnnotation, allocation)
}

func parseTaken(raw string) (definition.Resources, error) {
	keys := map[string]int64{}
	if raw == "" {
		return definition.Resources{}, nil
	}
	for _, part := range strings.Split(raw, ",") {
		key, qty, _ := strings.Cut(part, "=")
		n, err := strconv.ParseInt(qty, 10, 64)
		if err != nil {
			return definition.Resources{}, err
		}
		keys[key] = n
	}
	return definition.NewResources(keys), nil
}

func writeTaken(b *corev1.Binding, annotation string, allocation definition.Resources) error {
	if allocation.IsZero() {
		return nil
	}
	parts := []string{}
	for _, name := range allocation.Names() {
		parts = append(parts, fmt.Sprintf("%s=%d", name, allocation.Get(name)))
	}
	if b.Annotations == nil {
		b.Annotations = map[string]string{}
	}
	b.Annotations[annotation] = strings.Join(parts, ",")
	return nil
}

func TestFakeAdapters_KeepTheAdapterPromises(t *testing.T) {
	adaptertest.Check(t, laneAdapter{}, adaptertest.Case{
		Node:       laneNode(2),
		Pod:        &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{laneShareAnnotation: "40"}}},
		Allocation: definition.NewResources(map[string]int64{"lane:1": 40}),
	})
	portNode := testNode("4", "8Gi")
	portNode.Annotations = map[string]string{portsAnnotation: "a,b,c"}
	adaptertest.Check(t, portAdapter{}, adaptertest.Case{
		Node:       portNode,
		Pod:        &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{portsWantedAnnotation: "2"}}},
		Allocation: definition.NewResources(map[string]int64{"port-a": 1, "port-c": 1}),
	})
}

func laneNode(lanes int) *corev1.Node {
	node := testNode("4", "8Gi")
	node.Annotations = map[string]string{lanesAnnotation: strconv.Itoa(lanes)}
	return node
}

// laneReplicaSet is testReplicaSet whose Pod asks for a share of a lane, and, when
// taken is not "", already carries the lane it was placed on (as a Pod a plugin of
// kube-scheduler has placed does).
func laneReplicaSet(namePrefix string, executionDuration time.Duration, share, taken string) *appsv1.ReplicaSet {
	rs := testReplicaSet(namePrefix, "1", 0, executionDuration)
	rs.Spec.Template.Annotations[laneShareAnnotation] = share
	if taken != "" {
		rs.Spec.Template.Annotations[laneTakenAnnotation] = taken
	}
	return rs
}

func runWithAdapters(
	t *testing.T, w *fakeRecordWriter, spec definition.SchedulerSpec, adapters []definition.Adapter,
	generator func(chan<- definition.Event),
) int {
	t.Helper()
	scenario := WithScenario("test", 1, generator, testIdentity(), spec, definition.WithAdapters(adapters...))
	return runScenarioExitCode(t, w, scenario)
}

// adapterFirstFit places each pending Pod on the first node Apply accepts, giving a Pod
// that asks for a lane the first lane of the node with enough free, and a Pod that asks
// for ports the first ports that are free. It knows the two fake adapters above.
func adapterFirstFit() (definition.Scheduler, error) {
	return schedulerFunc(func(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
		var out []definition.Decision
		state := s
		for _, p := range s.Pending {
			for _, n := range state.Nodes {
				alloc := map[string]int64{}
				if d, ok := p.Details["lane"]; ok {
					var raw struct {
						Share int64 `json:"share"`
					}
					if err := d.Decode(&raw); err != nil {
						return nil, err
					}
					for _, name := range n.Free.Names() {
						if strings.HasPrefix(name, "lane:") && n.Free.Get(name) >= raw.Share {
							alloc[name] = raw.Share
							break
						}
					}
				}
				if d, ok := p.Details["port"]; ok {
					var count int
					if err := d.Decode(&count); err != nil {
						return nil, err
					}
					picked := 0
					for _, name := range n.Free.Names() {
						if picked < count && strings.HasPrefix(name, "port-") {
							alloc[name] = 1
							picked++
						}
					}
				}
				bind := definition.Bind{Pod: p.Key, Node: n.Name, Allocation: definition.NewResources(alloc)}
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
	}), nil
}

func createTaskImmutable(t *testing.T, lines []map[string]any) map[string]any {
	t.Helper()
	for _, r := range findTransitions(lines, "create_task", "") {
		if imm, ok := r["task_immutable"].(map[string]any); ok {
			return imm
		}
	}
	t.Fatalf("no create_task record with task_immutable in %v", lines)
	return nil
}

func registerNodeCapacity(t *testing.T, lines []map[string]any) map[string]any {
	t.Helper()
	for _, r := range findTransitions(lines, "register_node", "") {
		if r["state"] != "resource_capacity" {
			continue
		}
		after, ok := r["after"].(map[string]any)
		if !ok {
			t.Fatalf("register_node resource_capacity after is not an object: %v", r["after"])
		}
		return after
	}
	t.Fatalf("no register_node resource_capacity record in %v", lines)
	return nil
}

// TestRun_WritesTheAdaptersRequestDetailToTheTaskCreationLine covers the record of a Pod
// that asks for something only an adapter reads: the line that creates its task carries
// the adapter's request detail next to the ordinary resource request, keyed by the
// adapter's kind.
func TestRun_WritesTheAdaptersRequestDetailToTheTaskCreationLine(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(2), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("lane-job", 10*time.Second, "40", ""), 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	imm := createTaskImmutable(t, w.linesCopy())
	detail, ok := imm["request_detail"].(map[string]any)
	if !ok {
		t.Fatalf("task_immutable has no request_detail object: %v", imm)
	}
	lane, ok := detail["lane"].(map[string]any)
	if !ok || lane["share"] != float64(40) {
		t.Errorf("request_detail = %v, want {lane: {share: 40}}", detail)
	}
	if request, _ := imm["resource_request"].(map[string]any); request["cpu"] != "1" {
		t.Errorf("resource_request = %v, want it to keep the ordinary cpu request", imm["resource_request"])
	}
}

func TestRun_WritesNoRequestDetailForAPodThatAsksNothingOfTheAdapters(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(2), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("plain", "1", 0, 10*time.Second), 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	if imm := createTaskImmutable(t, w.linesCopy()); imm["request_detail"] != nil {
		t.Errorf("request_detail = %v, want none for a Pod the adapter reads nothing from", imm["request_detail"])
	}
}

// TestRun_RecordsTheAdapterKeysNextToTheNodesAllocatableResources covers a node's
// resource_capacity: the keys the adapter returned, under the names it gave them, next to
// what Kubernetes counts.
func TestRun_RecordsTheAdapterKeysNextToTheNodesAllocatableResources(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(2), 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	capacity := registerNodeCapacity(t, w.linesCopy())
	if capacity["cpu"] != "4" || capacity["lane:0"] != "100" || capacity["lane:1"] != "100" {
		t.Errorf("resource_capacity = %v, want cpu 4 and lane:0, lane:1 of 100", capacity)
	}
}

// TestRun_RecordsTheAdapterAllocationOfAPodACustomSchedulerPlaced covers the allocation
// the scheduler decided (Bind.Allocation) reaching the record, written through the
// adapter to the Binding and read back from the bound Pod.
func TestRun_RecordsTheAdapterAllocationOfAPodACustomSchedulerPlaced(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(2), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("lane-job", 10*time.Second, "40", ""), 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	after := assignNodeAllocatedResourceAfterOf(t, w.linesCopy())
	if after["cpu"] != "1" || after["lane:0"] != "40" {
		t.Errorf("allocated_resource = %v, want cpu 1 and lane:0 of 40", after)
	}
}

// TestRun_ReadsTheAdapterAllocationOfAPodKubeSchedulerPlaced covers a run with
// kube-scheduler: the Pod already carries the allocation (a plugin of kube-scheduler wrote
// it), and the record gets what the adapter reads from it.
func TestRun_ReadsTheAdapterAllocationOfAPodKubeSchedulerPlaced(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.KubeSchedulerSpec{}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(2), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("lane-job", 10*time.Second, "40", "lane:1=40"), 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	after := assignNodeAllocatedResourceAfterOf(t, w.linesCopy())
	if after["lane:1"] != "40" {
		t.Errorf("allocated_resource = %v, want lane:1 of 40", after)
	}
}

// TestRun_FailsWhenKubeSchedulerPlacesPodsPastAKeysCapacity covers two Pods that each
// hold 60 of the one lane a node has (100): their allocations together exceed what the
// key holds.
func TestRun_FailsWhenKubeSchedulerPlacesPodsPastAKeysCapacity(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.KubeSchedulerSpec{}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(1), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("first", 10*time.Second, "60", "lane:0=60"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("second", 10*time.Second, "60", "lane:0=60"), 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when the allocations on a key exceed its capacity")
	}
}

func TestRun_CountsAKeyAgainAfterThePodHoldingItIsGone(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.KubeSchedulerSpec{}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(1), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("first", 5*time.Second, "60", "lane:0=60"), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("second", 5*time.Second, "60", "lane:0=60"), 10*time.Second)
	})
	if code != 0 {
		t.Errorf("evaluator.Run: exit code %d, want 0: the first Pod completed before the second was placed", code)
	}
}

func TestRun_FailsWhenKubeSchedulerPlacesAPodWithAnAllocationThatDoesNotSatisfyItsRequest(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.KubeSchedulerSpec{}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(2), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("short", 10*time.Second, "60", "lane:0=30"), 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when the allocation is smaller than the request")
	}
}

func TestRun_FailsWhenTheAdapterDoesNotReadBackWhatItWrote(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, []definition.Adapter{laneAdapter{losesAllocation: true}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(2), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("lane-job", 10*time.Second, "40", ""), 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when the allocation cannot be read back")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none: a decision whose allocation does not round-trip is not applied", len(assigned))
	}
}

func TestRun_FailsWhenACustomSchedulersAllocationDoesNotSatisfyTheRequest(t *testing.T) {
	short := func() (definition.Scheduler, error) {
		return schedulerFunc(func(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
			var out []definition.Decision
			for _, p := range s.Pending {
				out = append(out, definition.Bind{Pod: p.Key, Node: s.Nodes[0].Name, Allocation: definition.NewResources(map[string]int64{"lane:0": 10})})
			}
			return out, nil
		}), nil
	}
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: short}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, laneNode(2), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("lane-job", 10*time.Second, "40", ""), 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero for an allocation of 10 against a request of 40")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none", len(assigned))
	}
}

// portAndLaneNode is a node with lanes and ports, which also has the resource the port
// adapter takes over as an allocatable resource.
func portAndLaneNode() *corev1.Node {
	node := laneNode(1)
	node.Annotations[portsAnnotation] = "a,b"
	node.Status.Allocatable[portCountResource] = resource.MustParse("2")
	node.Status.Capacity[portCountResource] = resource.MustParse("2")
	return node
}

func portReplicaSet(namePrefix string, ports string) *appsv1.ReplicaSet {
	rs := testReplicaSet(namePrefix, "1", 0, 10*time.Second)
	rs.Spec.Template.Annotations[portsWantedAnnotation] = ports
	rs.Spec.Template.Spec.Containers[0].Resources.Requests[portCountResource] = resource.MustParse(ports)
	rs.Spec.Template.Spec.Containers[0].Resources.Limits[portCountResource] = resource.MustParse(ports)
	return rs
}

// TestRun_TwoAdaptersEachReadTheirOwnKindOfRequestAndKeys covers a scenario with two
// adapters: each kind's request detail is in the record under its name, and the
// allocation of each kind's keys reaches the record.
func TestRun_TwoAdaptersEachReadTheirOwnKindOfRequestAndKeys(t *testing.T) {
	w := &fakeRecordWriter{}
	adapters := []definition.Adapter{laneAdapter{}, portAdapter{}}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, adapters, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, portAndLaneNode(), 0)
		rs := portReplicaSet("both", "2")
		rs.Spec.Template.Annotations[laneShareAnnotation] = "70"
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	lines := w.linesCopy()
	detail, _ := createTaskImmutable(t, lines)["request_detail"].(map[string]any)
	if _, ok := detail["lane"]; !ok {
		t.Errorf("request_detail = %v, want a lane entry", detail)
	}
	if detail["port"] != float64(2) {
		t.Errorf("request_detail = %v, want port: 2", detail)
	}
	after := assignNodeAllocatedResourceAfterOf(t, lines)
	if after["lane:0"] != "70" || after["port-a"] != "1" || after["port-b"] != "1" {
		t.Errorf("allocated_resource = %v, want lane:0 of 70 and port-a, port-b of 1", after)
	}
}

// TestRun_DoesNotCountAResourceAnAdapterTakesOverTwice covers the resource the port adapter
// takes over: the node's resource_capacity and the Pod's allocated_resource carry the
// adapter's keys instead of it.
func TestRun_DoesNotCountAResourceAnAdapterTakesOverTwice(t *testing.T) {
	w := &fakeRecordWriter{}
	adapters := []definition.Adapter{portAdapter{}}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, adapters, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, portAndLaneNode(), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, portReplicaSet("ports", "1"), 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	lines := w.linesCopy()
	if capacity := registerNodeCapacity(t, lines); capacity[portCountResource] != nil || capacity["port-a"] != "1" {
		t.Errorf("resource_capacity = %v, want port-a and no %s", capacity, portCountResource)
	}
	if after := assignNodeAllocatedResourceAfterOf(t, lines); after[portCountResource] != nil || after["port-a"] != "1" {
		t.Errorf("allocated_resource = %v, want port-a and no %s", after, portCountResource)
	}
}

func TestRun_TheClusterStateLeavesOutAResourceAnAdapterTakesOver(t *testing.T) {
	var states []definition.ClusterState
	capture := func() (definition.Scheduler, error) {
		return schedulerFunc(func(ctx context.Context, s definition.ClusterState) ([]definition.Decision, error) {
			states = append(states, s)
			first, _ := adapterFirstFit()
			return first.Schedule(ctx, s)
		}), nil
	}
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: capture}, []definition.Adapter{portAdapter{}}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, portAndLaneNode(), 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, portReplicaSet("ports", "1"), 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	for _, s := range states {
		if len(s.Pending) == 0 {
			continue
		}
		if got := s.Pending[0].Request.Get(portCountResource); got != 0 {
			t.Errorf("Pending[0].Request has %d of %s, want none: the port adapter takes it over", got, portCountResource)
		}
		if got := s.Nodes[0].Capacity.Get(portCountResource); got != 0 {
			t.Errorf("Nodes[0].Capacity has %d of %s, want none", got, portCountResource)
		}
		if got := s.Pending[0].Details["port"]; got.IsZero() {
			t.Errorf("Pending[0].Details = %v, want the port detail", s.Pending[0].Details)
		}
		return
	}
	t.Fatalf("the scheduler never saw a pending Pod")
}

// TestRun_TheClusterStateCarriesTheWholeCapacityOfAnAdaptersKeys covers the keys of an
// adapter in the ClusterState: a node's Capacity stays the same as Pods are placed, as
// opposed to its Free, so that a Scheduler that sizes a Pod against the node's capacity is
// not handed one that shrinks under it.
func TestRun_TheClusterStateCarriesTheWholeCapacityOfAnAdaptersKeys(t *testing.T) {
	var states []definition.ClusterState
	capture := func() (definition.Scheduler, error) {
		return schedulerFunc(func(ctx context.Context, s definition.ClusterState) ([]definition.Decision, error) {
			states = append(states, s)
			first, _ := adapterFirstFit()
			return first.Schedule(ctx, s)
		}), nil
	}
	const nodeName = "lane-capacity-node"
	w := &fakeRecordWriter{}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: capture}, []definition.Adapter{laneAdapter{}}, func(ch chan<- definition.Event) {
		node := laneNode(2)
		node.Name = nodeName
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("first", 10*time.Second, "50", ""), 0)
		// A second Pod submitted a second later, so that the scheduler is handed a state
		// while the first Pod still holds part of a lane.
		ch <- definition.NewEvent(definition.EventTypeCreate, laneReplicaSet("second", time.Second, "50", ""), time.Second)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}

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
	if got := node.Capacity.Get("lane:0") + node.Capacity.Get("lane:1"); got != 200 {
		t.Errorf("Capacity of the lane keys = %d, want 200 (2 lanes of 100 each)", got)
	}
	if got := node.Free.Get("lane:0") + node.Free.Get("lane:1"); got != 150 {
		t.Errorf("Free of the lane keys = %d, want 150 (200 less the 50 the first pod holds)", got)
	}
}

func TestRun_FailsWhenAnAdaptersKeyIsAResourceKubernetesKnows(t *testing.T) {
	w := &fakeRecordWriter{}
	start := time.Now()
	clash := keyAdapter{kind: "clash", key: "cpu"}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, []definition.Adapter{clash}, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
	})
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Errorf("evaluator.Run took %v, want it to fail at once: retrying cannot make the adapters' keys stop clashing", elapsed)
	}
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when an adapter's key is the name of cpu")
	}
}

func TestRun_FailsWhenTwoAdaptersReturnTheSameKey(t *testing.T) {
	w := &fakeRecordWriter{}
	start := time.Now()
	adapters := []definition.Adapter{keyAdapter{kind: "one", key: "shared"}, keyAdapter{kind: "two", key: "shared"}}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, adapters, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
	})
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Errorf("evaluator.Run took %v, want it to fail at once: retrying cannot make the adapters' keys stop clashing", elapsed)
	}
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when two adapters return the key shared")
	}
}

func TestRun_FailsWhenTwoAdaptersHaveTheSameKind(t *testing.T) {
	w := &fakeRecordWriter{}
	adapters := []definition.Adapter{keyAdapter{kind: "same", key: "a"}, keyAdapter{kind: "same", key: "b"}}
	code := runWithAdapters(t, w, definition.CustomSchedulerSpec{New: adapterFirstFit}, adapters, func(ch chan<- definition.Event) {
		ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when two adapters have the same Kind")
	}
}

// keyAdapter returns one fixed key of capacity 1 for every node and reads nothing from
// Pods.
type keyAdapter struct{ kind, key string }

func (a keyAdapter) Kind() string             { return a.kind }
func (a keyAdapter) OwnedResources() []string { return nil }
func (a keyAdapter) NodeKeys(*corev1.Node) (definition.Resources, error) {
	return definition.NewResources(map[string]int64{a.key: 1}), nil
}
func (keyAdapter) RequestDetail(*corev1.Pod) (definition.RequestDetail, error) {
	return definition.RequestDetail{}, nil
}
func (keyAdapter) Allocation(*corev1.Pod) (definition.Resources, error) {
	return definition.Resources{}, nil
}
func (keyAdapter) Satisfies(definition.RequestDetail, definition.Resources) error { return nil }
func (keyAdapter) WriteAllocation(*corev1.Binding, definition.Resources) error    { return nil }

// zonedNodes creates two nodes, named so that "a-node" sorts first, in zones a and b.
func zonedNodes(ch chan<- definition.Event) {
	for _, z := range []struct{ name, zone string }{{"a-node", "a"}, {"b-node", "b"}} {
		node := testNode("4", "8Gi")
		node.GenerateName = ""
		node.Name = z.name
		node.Labels = map[string]string{"zone": z.zone}
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
	}
}

// zonePodScheduler places every pending Pod on the node named node, whatever its
// constraints.
func placeOn(node string) func() (definition.Scheduler, error) {
	return func() (definition.Scheduler, error) {
		return schedulerFunc(func(_ context.Context, s definition.ClusterState) ([]definition.Decision, error) {
			var out []definition.Decision
			for _, p := range s.Pending {
				out = append(out, definition.Bind{Pod: p.Key, Node: node})
			}
			return out, nil
		}), nil
	}
}

func TestRun_AScheduleThatKeepsAPodsNodeSelectorPlacesItOnTheMatchingNode(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 1, placeOn("a-node"), func(ch chan<- definition.Event) {
		zonedNodes(ch)
		rs := testReplicaSet("zoned", "1", 0, 10*time.Second)
		rs.Spec.Template.Spec.NodeSelector = map[string]string{"zone": "a"}
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}
	assigned := findTransitions(w.linesCopy(), "assign_node", "")
	if len(assigned) == 0 {
		t.Fatalf("no assign_node record: the Pod was not placed")
	}
	if after := assigned[0]["after"]; after != "a-node" {
		t.Errorf("assign_node after = %v, want a-node", after)
	}
}

func TestRun_AScheduleThatBreaksAPodsNodeSelectorFailsWithoutPlacingIt(t *testing.T) {
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 1, placeOn("b-node"), func(ch chan<- definition.Event) {
		zonedNodes(ch)
		rs := testReplicaSet("zoned", "1", 0, 10*time.Second)
		rs.Spec.Template.Spec.NodeSelector = map[string]string{"zone": "a"}
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when the decision breaks the Pod's nodeSelector")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none: the decision that breaks the constraint is not applied", len(assigned))
	}
}

// placeOneConstrainedPod runs a custom scheduler that binds the Pod to the only node,
// after mutateNode and mutatePod have given the node and the Pod their constraints, and
// returns the exit code and the record.
func placeOneConstrainedPod(t *testing.T, mutateNode func(*corev1.Node), mutatePod func(*corev1.PodSpec)) (int, *fakeRecordWriter) {
	t.Helper()
	w := &fakeRecordWriter{}
	code := runCustomSchedulerEvaluatorExitCode(t, w, 1, placeOn("only-node"), func(ch chan<- definition.Event) {
		node := testNode("4", "8Gi")
		node.GenerateName = ""
		node.Name = "only-node"
		mutateNode(node)
		rs := testReplicaSet("constrained", "1", 0, 10*time.Second)
		mutatePod(&rs.Spec.Template.Spec)
		ch <- definition.NewEvent(definition.EventTypeCreate, node, 0)
		ch <- definition.NewEvent(definition.EventTypeCreate, rs, 0)
	})
	return code, w
}

func noChange[T any](*T) {}

func TestRun_ATaintThePodDoesNotTolerateKeepsItOffTheNode(t *testing.T) {
	taint := func(n *corev1.Node) {
		n.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule}}
	}
	code, w := placeOneConstrainedPod(t, taint, noChange[corev1.PodSpec])
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when the decision places a Pod on a node with a taint it does not tolerate")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none", len(assigned))
	}
}

func TestRun_ATolerationLetsAPodOntoATaintedNode(t *testing.T) {
	taint := func(n *corev1.Node) {
		n.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule}}
	}
	tolerate := func(s *corev1.PodSpec) {
		s.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "x", Effect: corev1.TaintEffectNoSchedule}}
	}
	code, w := placeOneConstrainedPod(t, taint, tolerate)
	if code != 0 {
		t.Fatalf("evaluator.Run: exit code %d, want 0 for a Pod that tolerates the taint", code)
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) == 0 {
		t.Errorf("no assign_node record: the Pod was not placed")
	}
}

func TestRun_AnUnschedulableNodeKeepsAPodOff(t *testing.T) {
	cordon := func(n *corev1.Node) { n.Spec.Unschedulable = true }
	code, w := placeOneConstrainedPod(t, cordon, noChange[corev1.PodSpec])
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when the decision places a Pod on an unschedulable node")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none", len(assigned))
	}
}

func TestRun_ARequiredNodeAffinityTheNodeDoesNotMeetKeepsAPodOff(t *testing.T) {
	require := func(s *corev1.PodSpec) {
		s.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"elsewhere"}}},
				}},
			},
		}}
	}
	code, w := placeOneConstrainedPod(t, noChange[corev1.Node], require)
	if code == 0 {
		t.Errorf("evaluator.Run: exit code 0, want non-zero when the node does not meet the Pod's required node affinity")
	}
	if assigned := findTransitions(w.linesCopy(), "assign_node", ""); len(assigned) != 0 {
		t.Errorf("found %d assign_node record(s), want none", len(assigned))
	}
}
