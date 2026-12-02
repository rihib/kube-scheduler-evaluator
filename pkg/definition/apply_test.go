package definition

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// slotAdapter is an Adapter of an invented kind: a node has numbered slots (key
// "<kind>/<n>") of capacity 100 each, and a Pod asks for a total number of units. An
// allocation satisfies a request when it adds up to exactly the requested units. It
// stands in for any adapter; Apply knows nothing of its keys.
type slotAdapter struct{ kind string }

func (a slotAdapter) Kind() string             { return a.kind }
func (a slotAdapter) OwnedResources() []string { return nil }
func (a slotAdapter) NodeKeys(*corev1.Node) (Resources, error) {
	return Resources{}, nil
}
func (a slotAdapter) RequestDetail(*corev1.Pod) (RequestDetail, error) { return RequestDetail{}, nil }
func (a slotAdapter) Allocation(*corev1.Pod) (Resources, error)        { return Resources{}, nil }
func (a slotAdapter) WriteAllocation(*corev1.Binding, Resources) error { return nil }

func (a slotAdapter) Satisfies(detail RequestDetail, allocation Resources) error {
	var want int64
	if !detail.IsZero() {
		if err := json.Unmarshal(detail.JSON(), &want); err != nil {
			return err
		}
	}
	var got int64
	for _, name := range allocation.Names() {
		if !strings.HasPrefix(name, a.kind+"/") {
			return fmt.Errorf("key %q is not of kind %q", name, a.kind)
		}
		got += allocation.Get(name)
	}
	if got != want {
		return fmt.Errorf("allocated %d units, the request is for %d", got, want)
	}
	return nil
}

func units(n int64) RequestDetail {
	d, err := NewRequestDetail(n)
	if err != nil {
		panic(err)
	}
	return d
}

func res(m map[string]int64) Resources { return NewResources(m) }

// testState has two nodes: "a" with 4000 cpu, 2 pod slots and two "slot" keys of 100, and
// "b" with 1000 cpu, 1 pod slot and no adapter key.
func testState(pending ...PendingPod) ClusterState {
	a := NewNode("a", res(map[string]int64{"cpu": 4000, "memory": 1000, "slot/0": 100, "slot/1": 100}), 2,
		map[string]string{"slot/0": "slot", "slot/1": "slot"})
	b := NewNode("b", res(map[string]int64{"cpu": 1000, "memory": 1000}), 1, nil)
	return NewClusterState([]Adapter{slotAdapter{kind: "slot"}}, []Node{a, b}, pending)
}

func pod(name string, request map[string]int64) PendingPod {
	return PendingPod{Key: PodKey{Namespace: "ns", Name: name}, Request: res(request)}
}

func bind(name, node string, allocation map[string]int64) Bind {
	return Bind{Pod: PodKey{Namespace: "ns", Name: name}, Node: node, Allocation: res(allocation)}
}

func nodeOf(t *testing.T, s ClusterState, name string) Node {
	t.Helper()
	for _, n := range s.Nodes {
		if n.Name == name {
			return n
		}
	}
	t.Fatalf("no node %q in the state", name)
	return Node{}
}

func TestApply_BindReducesTheNodesFreeResourcesAndPodSlots(t *testing.T) {
	s := testState(pod("p", map[string]int64{"cpu": 1000, "memory": 200}))
	got, err := Apply(s, bind("p", "a", nil))
	if err != nil {
		t.Fatalf("Apply: unexpected error %v", err)
	}
	n := nodeOf(t, got, "a")
	if want := res(map[string]int64{"cpu": 3000, "memory": 800, "slot/0": 100, "slot/1": 100}); n.Free != want {
		t.Errorf("Free = %v, want %v", n.Free, want)
	}
	if n.FreePods != 1 {
		t.Errorf("FreePods = %d, want 1", n.FreePods)
	}
	if n.Capacity != s.Nodes[0].Capacity {
		t.Errorf("Capacity changed to %v", n.Capacity)
	}
}

func TestApply_BindRemovesThePodFromPending(t *testing.T) {
	s := testState(pod("p", map[string]int64{"cpu": 1000}), pod("q", map[string]int64{"cpu": 1000}))
	got, err := Apply(s, bind("p", "a", nil))
	if err != nil {
		t.Fatalf("Apply: unexpected error %v", err)
	}
	if len(got.Pending) != 1 || got.Pending[0].Key.Name != "q" {
		t.Errorf("Pending = %v, want only q", got.Pending)
	}
}

func TestApply_DoesNotChangeTheStateItWasGiven(t *testing.T) {
	s := testState(pod("p", map[string]int64{"cpu": 1000}))
	if _, err := Apply(s, bind("p", "a", nil)); err != nil {
		t.Fatalf("Apply: unexpected error %v", err)
	}
	if len(s.Pending) != 1 {
		t.Errorf("Pending of the original has %d Pods, want 1", len(s.Pending))
	}
	if n := nodeOf(t, s, "a"); n.Free.Get("cpu") != 4000 || n.FreePods != 2 {
		t.Errorf("the original node changed: free cpu %d, free pods %d", n.Free.Get("cpu"), n.FreePods)
	}
}

func TestApply_FitsExactlyAtTheNodesFreeResources(t *testing.T) {
	s := testState(pod("p", map[string]int64{"cpu": 1000, "memory": 1000}))
	if _, err := Apply(s, bind("p", "b", nil)); err != nil {
		t.Errorf("Apply: unexpected error %v for a request equal to the free resources", err)
	}
}

func TestApply_DecisionsApplyInOrderOnTheStateTheyReturn(t *testing.T) {
	s := testState(pod("p", map[string]int64{"cpu": 1000}), pod("q", map[string]int64{"cpu": 1000}))
	s1, err := Apply(s, bind("p", "b", nil))
	if err != nil {
		t.Fatalf("Apply p: %v", err)
	}
	_, err = Apply(s1, bind("q", "b", nil))
	if !errors.Is(err, ErrDoesNotFit) {
		t.Errorf("Apply q on the full node b: error = %v, want ErrDoesNotFit", err)
	}
}

func TestApply_RejectsAPodThatDoesNotFit(t *testing.T) {
	tests := []struct {
		name    string
		request map[string]int64
		node    string
	}{
		{"cpu over the free cpu", map[string]int64{"cpu": 1001}, "b"},
		{"memory over the free memory", map[string]int64{"cpu": 1, "memory": 1001}, "a"},
		{"a resource the node does not have", map[string]int64{"nvidia.com/gpu": 1}, "a"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := testState(pod("p", tt.request))
			_, err := Apply(s, bind("p", tt.node, nil))
			if !errors.Is(err, ErrDoesNotFit) {
				t.Errorf("Apply error = %v, want ErrDoesNotFit", err)
			}
		})
	}
}

func TestApply_RejectsANodeWithNoFreePodSlot(t *testing.T) {
	s := testState(pod("p", map[string]int64{"cpu": 1}), pod("q", map[string]int64{"cpu": 1}))
	s1, err := Apply(s, bind("p", "b", nil))
	if err != nil {
		t.Fatalf("Apply p: %v", err)
	}
	if _, err := Apply(s1, bind("q", "b", nil)); !errors.Is(err, ErrDoesNotFit) {
		t.Errorf("Apply q on the node with no slot left: error = %v, want ErrDoesNotFit", err)
	}
}

func TestApply_AllocationTakesTheAdapterKeysFreeQuantity(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1000})
	p.Details = map[string]RequestDetail{"slot": units(60)}
	got, err := Apply(testState(p), bind("p", "a", map[string]int64{"slot/1": 60}))
	if err != nil {
		t.Fatalf("Apply: unexpected error %v", err)
	}
	if free := nodeOf(t, got, "a").Free; free.Get("slot/1") != 40 || free.Get("slot/0") != 100 {
		t.Errorf("Free = %v, want slot/1=40 and slot/0=100", free)
	}
}

func TestApply_RejectsAnAllocationOverTheKeysFreeQuantity(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.Details = map[string]RequestDetail{"slot": units(60)}
	q := pod("q", map[string]int64{"cpu": 1})
	q.Details = map[string]RequestDetail{"slot": units(60)}
	s1, err := Apply(testState(p, q), bind("p", "a", map[string]int64{"slot/1": 60}))
	if err != nil {
		t.Fatalf("Apply p: %v", err)
	}
	if _, err := Apply(s1, bind("q", "a", map[string]int64{"slot/1": 60})); !errors.Is(err, ErrDoesNotFit) {
		t.Errorf("Apply q on slot/1 with 40 left: error = %v, want ErrDoesNotFit", err)
	}
}

func TestApply_RejectsAnAllocationOfAKeyTheNodeDoesNotHave(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.Details = map[string]RequestDetail{"slot": units(10)}
	_, err := Apply(testState(p), bind("p", "a", map[string]int64{"slot/9": 10}))
	if !errors.Is(err, ErrInvalidDecision) {
		t.Errorf("Apply error = %v, want ErrInvalidDecision", err)
	}
}

func TestApply_RejectsAnAllocationThatDoesNotSatisfyTheRequestDetail(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.Details = map[string]RequestDetail{"slot": units(60)}
	_, err := Apply(testState(p), bind("p", "a", map[string]int64{"slot/0": 50}))
	if !errors.Is(err, ErrInvalidDecision) {
		t.Errorf("Apply error = %v, want ErrInvalidDecision", err)
	}
}

func TestApply_RejectsNoAllocationForAPodThatRequestsOne(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.Details = map[string]RequestDetail{"slot": units(60)}
	_, err := Apply(testState(p), bind("p", "a", nil))
	if !errors.Is(err, ErrInvalidDecision) {
		t.Errorf("Apply error = %v, want ErrInvalidDecision", err)
	}
}

func TestApply_RejectsAnAllocationForAPodThatRequestsNothingOfTheAdapter(t *testing.T) {
	_, err := Apply(testState(pod("p", map[string]int64{"cpu": 1})), bind("p", "a", map[string]int64{"slot/0": 10}))
	if !errors.Is(err, ErrInvalidDecision) {
		t.Errorf("Apply error = %v, want ErrInvalidDecision", err)
	}
}

func TestApply_HandsEachAdapterOnlyItsOwnKeys(t *testing.T) {
	a := NewNode("a", res(map[string]int64{"cpu": 4000, "slot/0": 100, "wide/0": 100}), 2,
		map[string]string{"slot/0": "slot", "wide/0": "wide"})
	p := pod("p", map[string]int64{"cpu": 1})
	p.Details = map[string]RequestDetail{"slot": units(10), "wide": units(20)}
	s := NewClusterState([]Adapter{slotAdapter{kind: "slot"}, slotAdapter{kind: "wide"}}, []Node{a}, []PendingPod{p})
	if _, err := Apply(s, bind("p", "a", map[string]int64{"slot/0": 10, "wide/0": 20})); err != nil {
		t.Errorf("Apply: unexpected error %v: each adapter should see only its own key", err)
	}
}

func TestApply_RejectsAPodThatIsNotPending(t *testing.T) {
	_, err := Apply(testState(pod("p", map[string]int64{"cpu": 1})), bind("ghost", "a", nil))
	if !errors.Is(err, ErrInvalidDecision) {
		t.Errorf("Apply error = %v, want ErrInvalidDecision", err)
	}
}

func TestApply_RejectsAPodAlreadyBound(t *testing.T) {
	s := testState(pod("p", map[string]int64{"cpu": 1}))
	s1, err := Apply(s, bind("p", "a", nil))
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := Apply(s1, bind("p", "a", nil)); !errors.Is(err, ErrInvalidDecision) {
		t.Errorf("Apply of the same Pod again: error = %v, want ErrInvalidDecision", err)
	}
}

func TestApply_RejectsANodeThatDoesNotExist(t *testing.T) {
	_, err := Apply(testState(pod("p", map[string]int64{"cpu": 1})), bind("p", "no-such-node", nil))
	if !errors.Is(err, ErrInvalidDecision) {
		t.Errorf("Apply error = %v, want ErrInvalidDecision", err)
	}
}

type notADecision struct{}

func (notADecision) isDecision() {}

func TestApply_RejectsADecisionOfAnUnknownKind(t *testing.T) {
	_, err := Apply(testState(pod("p", map[string]int64{"cpu": 1})), notADecision{})
	if !errors.Is(err, ErrInvalidDecision) {
		t.Errorf("Apply error = %v, want ErrInvalidDecision", err)
	}
}

func withLabels(s ClusterState, node string, labels map[string]string) ClusterState {
	for i := range s.Nodes {
		if s.Nodes[i].Name == node {
			s.Nodes[i].Labels = labels
		}
	}
	return s
}

func TestApply_NodeSelectorMustMatchTheNodesLabels(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.NodeSelector = map[string]string{"zone": "a"}
	s := testState(p)
	s = withLabels(s, "a", map[string]string{"zone": "a"})
	s = withLabels(s, "b", map[string]string{"zone": "b"})

	if _, err := Apply(s, bind("p", "a", nil)); err != nil {
		t.Errorf("Apply on the matching node: unexpected error %v", err)
	}
	_, err := Apply(s, bind("p", "b", nil))
	if !errors.Is(err, ErrDoesNotFit) {
		t.Fatalf("Apply on the other node: error = %v, want ErrDoesNotFit", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "ns/p") || !strings.Contains(msg, "nodeSelector") {
		t.Errorf("error %q should name the Pod and the nodeSelector", msg)
	}
}

func requiredAffinity(key string, values ...string) *corev1.NodeAffinity {
	return &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: key, Operator: corev1.NodeSelectorOpIn, Values: values}},
			}},
		},
	}
}

func TestApply_RequiredNodeAffinityMustMatch(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.NodeAffinity = requiredAffinity("zone", "a")
	s := withLabels(withLabels(testState(p), "a", map[string]string{"zone": "a"}), "b", map[string]string{"zone": "b"})

	if _, err := Apply(s, bind("p", "a", nil)); err != nil {
		t.Errorf("Apply on the matching node: unexpected error %v", err)
	}
	_, err := Apply(s, bind("p", "b", nil))
	if !errors.Is(err, ErrDoesNotFit) {
		t.Fatalf("Apply on the other node: error = %v, want ErrDoesNotFit", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "ns/p") || !strings.Contains(msg, "node affinity") {
		t.Errorf("error %q should name the Pod and the node affinity", msg)
	}
}

func TestApply_PreferredNodeAffinityIsNotChecked(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.NodeAffinity = &corev1.NodeAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
			Weight: 10,
			Preference: corev1.NodeSelectorTerm{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}},
			},
		}},
	}
	s := withLabels(testState(p), "b", map[string]string{"zone": "b"})
	if _, err := Apply(s, bind("p", "b", nil)); err != nil {
		t.Errorf("Apply: unexpected error %v: a preferred affinity is not a condition", err)
	}
}

func withTaints(s ClusterState, node string, taints ...corev1.Taint) ClusterState {
	for i := range s.Nodes {
		if s.Nodes[i].Name == node {
			s.Nodes[i].Taints = taints
		}
	}
	return s
}

func TestApply_ATaintThePodDoesNotTolerateKeepsItOut(t *testing.T) {
	for _, effect := range []corev1.TaintEffect{corev1.TaintEffectNoSchedule, corev1.TaintEffectNoExecute} {
		t.Run(string(effect), func(t *testing.T) {
			s := withTaints(testState(pod("p", map[string]int64{"cpu": 1})), "a", corev1.Taint{Key: "dedicated", Value: "x", Effect: effect})
			_, err := Apply(s, bind("p", "a", nil))
			if !errors.Is(err, ErrDoesNotFit) {
				t.Fatalf("Apply error = %v, want ErrDoesNotFit", err)
			}
			if msg := err.Error(); !strings.Contains(msg, "ns/p") || !strings.Contains(msg, "taint") {
				t.Errorf("error %q should name the Pod and the taint", msg)
			}
		})
	}
}

func TestApply_ATolerationLetsThePodOntoATaintedNode(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "x", Effect: corev1.TaintEffectNoSchedule}}
	s := withTaints(testState(p), "a", corev1.Taint{Key: "dedicated", Value: "x", Effect: corev1.TaintEffectNoSchedule})
	if _, err := Apply(s, bind("p", "a", nil)); err != nil {
		t.Errorf("Apply: unexpected error %v", err)
	}
}

func TestApply_APreferNoScheduleTaintDoesNotKeepThePodOut(t *testing.T) {
	s := withTaints(testState(pod("p", map[string]int64{"cpu": 1})), "a", corev1.Taint{Key: "soft", Effect: corev1.TaintEffectPreferNoSchedule})
	if _, err := Apply(s, bind("p", "a", nil)); err != nil {
		t.Errorf("Apply: unexpected error %v", err)
	}
}

func TestApply_AnUnschedulableNodeKeepsThePodOut(t *testing.T) {
	s := testState(pod("p", map[string]int64{"cpu": 1}))
	s.Nodes[0].Unschedulable = true
	_, err := Apply(s, bind("p", "a", nil))
	if !errors.Is(err, ErrDoesNotFit) {
		t.Fatalf("Apply error = %v, want ErrDoesNotFit", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "ns/p") || !strings.Contains(msg, "unschedulable") {
		t.Errorf("error %q should name the Pod and say the node is unschedulable", msg)
	}
}

func TestApply_AnUnschedulableNodeTakesAPodThatToleratesIt(t *testing.T) {
	p := pod("p", map[string]int64{"cpu": 1})
	p.Tolerations = []corev1.Toleration{{Key: corev1.TaintNodeUnschedulable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}
	s := testState(p)
	s.Nodes[0].Unschedulable = true
	if _, err := Apply(s, bind("p", "a", nil)); err != nil {
		t.Errorf("Apply: unexpected error %v", err)
	}
}

func TestSplitByKind_DividesTheAllocationByTheKindOfEachKey(t *testing.T) {
	got, err := SplitByKind(res(map[string]int64{"a/0": 1, "b/0": 2, "a/1": 3}), map[string]string{"a/0": "a", "a/1": "a", "b/0": "b"})
	if err != nil {
		t.Fatalf("SplitByKind: %v", err)
	}
	if got["a"] != res(map[string]int64{"a/0": 1, "a/1": 3}) || got["b"] != res(map[string]int64{"b/0": 2}) || len(got) != 2 {
		t.Errorf("SplitByKind = %v, want a: a/0=1 a/1=3 and b: b/0=2", got)
	}
}

func TestSplitByKind_RejectsAKeyWithoutAKindAndANegativeQuantity(t *testing.T) {
	kinds := map[string]string{"a/0": "a"}
	if _, err := SplitByKind(res(map[string]int64{"unknown": 1}), kinds); err == nil {
		t.Errorf("SplitByKind returned no error for a key with no kind")
	}
	if _, err := SplitByKind(res(map[string]int64{"a/0": -1}), kinds); err == nil {
		t.Errorf("SplitByKind returned no error for a negative quantity")
	}
}
