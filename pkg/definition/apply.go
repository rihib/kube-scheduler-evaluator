package definition

import (
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
)

// Apply returns the state that results from applying d to s, or an error if it cannot
// be applied. s itself is unchanged: Apply is a pure function, so that a Scheduler's
// own checks of what fits and the caller's validation of its decisions always agree,
// because both call this same function.
//
// The error wraps ErrInvalidDecision when the decision itself is wrong (see there), and
// ErrDoesNotFit when the Pod cannot go on that node although another might take it.
func Apply(s ClusterState, d Decision) (ClusterState, error) {
	b, ok := d.(Bind)
	if !ok {
		return ClusterState{}, fmt.Errorf("definition.Apply: %w: unknown decision type %T", ErrInvalidDecision, d)
	}
	return applyBind(s, b)
}

func applyBind(s ClusterState, b Bind) (ClusterState, error) {
	podIndex := slices.IndexFunc(s.Pending, func(p PendingPod) bool { return p.Key == b.Pod })
	if podIndex < 0 {
		return ClusterState{}, fmt.Errorf("definition.Apply: %w: pod %s is not pending", ErrInvalidDecision, podName(b.Pod))
	}
	pod := s.Pending[podIndex]
	nodeIndex := slices.IndexFunc(s.Nodes, func(n Node) bool { return n.Name == b.Node })
	if nodeIndex < 0 {
		return ClusterState{}, fmt.Errorf("definition.Apply: %w: pod %s is bound to node %q, which does not exist", ErrInvalidDecision, podName(b.Pod), b.Node)
	}
	node := s.Nodes[nodeIndex]

	if err := SatisfyAll(s.Adapters, pod.Details, node.KeyKinds, b.Allocation); err != nil {
		return ClusterState{}, fmt.Errorf("definition.Apply: %w: pod %s on node %q: %w", ErrInvalidDecision, podName(pod.Key), node.Name, err)
	}
	if err := checkPlacementConstraints(pod, node); err != nil {
		return ClusterState{}, err
	}
	if node.FreePods < 1 {
		return ClusterState{}, fmt.Errorf("definition.Apply: %w: node %q has no free pod slot for pod %s", ErrDoesNotFit, node.Name, podName(pod.Key))
	}
	if name, over := pod.Request.FirstExceeding(node.Free); over {
		return ClusterState{}, fmt.Errorf("definition.Apply: %w: pod %s requests %d of %s, node %q has %d free",
			ErrDoesNotFit, podName(pod.Key), pod.Request.Get(name), name, node.Name, node.Free.Get(name))
	}
	if name, over := b.Allocation.FirstExceeding(node.Free); over {
		return ClusterState{}, fmt.Errorf("definition.Apply: %w: pod %s is allocated %d of %s, node %q has %d free",
			ErrDoesNotFit, podName(pod.Key), b.Allocation.Get(name), name, node.Name, node.Free.Get(name))
	}

	nodes := slices.Clone(s.Nodes)
	nodes[nodeIndex].Free = node.Free.Sub(pod.Request).Sub(b.Allocation)
	nodes[nodeIndex].FreePods = node.FreePods - 1
	pending := slices.Clone(s.Pending)
	pending = slices.Delete(pending, podIndex, podIndex+1)
	out := s
	out.Nodes = nodes
	out.Pending = pending
	return out, nil
}

// SplitByKind divides allocation by the Kind of the adapter that owns each key, told by
// keyKinds. It fails for a key keyKinds does not name, and for a negative quantity.
func SplitByKind(allocation Resources, keyKinds map[string]string) (map[string]Resources, error) {
	byKind := make(map[string]map[string]int64)
	for _, name := range allocation.Names() {
		kind, ok := keyKinds[name]
		if !ok {
			return nil, fmt.Errorf("the allocation names %q, which the node does not have", name)
		}
		qty := allocation.Get(name)
		if qty < 0 {
			return nil, fmt.Errorf("the allocation holds %d of %q", qty, name)
		}
		if byKind[kind] == nil {
			byKind[kind] = make(map[string]int64)
		}
		byKind[kind][name] = qty
	}
	out := make(map[string]Resources, len(byKind))
	for kind, quantities := range byKind {
		out[kind] = NewResources(quantities)
	}
	return out, nil
}

// SatisfyAll asks every adapter whether its part of allocation (see SplitByKind) satisfies
// the request detail it read (details, keyed by Kind). An adapter with no keys in the
// allocation is asked too, with the zero Resources, so that it can refuse an allocation
// that is missing. Apply and the evaluator's check of the Pods kube-scheduler bound both
// decide through this function.
func SatisfyAll(adapters []Adapter, details map[string]RequestDetail, keyKinds map[string]string, allocation Resources) error {
	byKind, err := SplitByKind(allocation, keyKinds)
	if err != nil {
		return err
	}
	for _, a := range adapters {
		if err := a.Satisfies(details[a.Kind()], byKind[a.Kind()]); err != nil {
			return fmt.Errorf("the allocation does not satisfy the %s request: %w", a.Kind(), err)
		}
	}
	return nil
}

// checkPlacementConstraints checks the Pod's constraints that one node alone decides, with
// the same meaning as kube-scheduler's NodeAffinity (the nodeSelector and the required
// node affinity), TaintToleration (NoSchedule and NoExecute taints) and NodeUnschedulable
// plugins. The conditions that are not required (a preferred node affinity, a
// PreferNoSchedule taint) are not checked.
func checkPlacementConstraints(pod PendingPod, node Node) error {
	if len(pod.NodeSelector) > 0 && !labels.SelectorFromSet(pod.NodeSelector).Matches(labels.Set(node.Labels)) {
		return fmt.Errorf("definition.Apply: %w: pod %s does not match the nodeSelector %v of node %q (labels %v)",
			ErrDoesNotFit, podName(pod.Key), pod.NodeSelector, node.Name, node.Labels)
	}
	if pod.NodeAffinity != nil && pod.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		stub := &corev1.Node{}
		stub.Name = node.Name
		stub.Labels = node.Labels
		matched, err := nodeaffinity.NewLazyErrorNodeSelector(pod.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution).Match(stub)
		if err != nil {
			return fmt.Errorf("definition.Apply: %w: pod %s has a node affinity that cannot be evaluated: %w", ErrInvalidDecision, podName(pod.Key), err)
		}
		if !matched {
			return fmt.Errorf("definition.Apply: %w: pod %s does not match the required node affinity of node %q (labels %v)",
				ErrDoesNotFit, podName(pod.Key), node.Name, node.Labels)
		}
	}
	if taint, untolerated := corev1helpers.FindMatchingUntoleratedTaint(node.Taints, pod.Tolerations, func(t *corev1.Taint) bool {
		return t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectNoExecute
	}); untolerated {
		return fmt.Errorf("definition.Apply: %w: pod %s does not tolerate the taint %s of node %q",
			ErrDoesNotFit, podName(pod.Key), taint.ToString(), node.Name)
	}
	if node.Unschedulable && !corev1helpers.TolerationsTolerateTaint(pod.Tolerations, &corev1.Taint{Key: corev1.TaintNodeUnschedulable, Effect: corev1.TaintEffectNoSchedule}) {
		return fmt.Errorf("definition.Apply: %w: node %q is unschedulable and pod %s does not tolerate it", ErrDoesNotFit, node.Name, podName(pod.Key))
	}
	return nil
}

func podName(k PodKey) string { return k.Namespace + "/" + k.Name }
