package cluster

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/internal/clock"
	"github.com/pfnet/kube-scheduler-evaluator/internal/util"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// runCustomSchedulerAndSettle asks the custom scheduler (CustomSchedulerSpec) for its
// decisions on the state as of now, validates and applies them, and waits for the
// informer cache to catch up with the fake API server: a run has settled when the cache
// shows every Pod the API server has, at the same version.
func (m *manager) runCustomSchedulerAndSettle(ctx context.Context) error {
	if err := m.runCustomScheduler(ctx); err != nil {
		return fmt.Errorf("cluster.WaitForScheduler: %w", err)
	}
	podList, err := m.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("cluster.WaitForScheduler: failed to list pods: %w", err)
	}
	if err := m.waitForInformerCaughtUp(ctx, podList.Items); err != nil {
		return fmt.Errorf("cluster.WaitForScheduler: %w", err)
	}
	return nil
}

// runCustomScheduler calls the custom scheduler once, validates the decisions it returns
// by applying them in order to the state it was handed, and applies none of them if any
// one does not pass. It does not wait for the informer to catch up; the caller does.
func (m *manager) runCustomScheduler(ctx context.Context) error {
	state, pods, err := m.buildClusterState(ctx)
	if err != nil {
		return fmt.Errorf("scheduler: %w", err)
	}
	decisions, err := m.customScheduler.Schedule(ctx, state)
	if err != nil {
		return fmt.Errorf("scheduler: %w", err)
	}
	if len(decisions) == 0 {
		return nil
	}

	bindings, err := m.validateDecisions(state, pods, decisions)
	if err != nil {
		return err
	}
	for _, b := range bindings {
		if err := m.client.CoreV1().Pods(b.Namespace).Bind(ctx, b, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("failed to apply the decision for pod %s/%s: %w", b.Namespace, b.Name, err)
		}
	}
	return nil
}

// validateDecisions applies every decision to state in the order returned
// (definition.Apply), so that two decisions placing on the same node in one call are
// checked against each other, not just against the original snapshot. It returns the
// Binding of each decision once every one of them passes, or the first error, with nothing
// applied either way.
//
// Before a Binding is returned, the allocation it carries is read back the way the
// recorder will read it from the bound Pod; if that is not the allocation of the decision,
// the adapter that wrote it does not keep its promise, and the run fails.
func (m *manager) validateDecisions(state definition.ClusterState, pods map[definition.PodKey]*corev1.Pod, decisions []definition.Decision) ([]*corev1.Binding, error) {
	keyKindsOf := make(map[string]map[string]string, len(state.Nodes))
	for _, n := range state.Nodes {
		keyKindsOf[n.Name] = n.KeyKinds
	}

	placed := make(map[definition.PodKey]bool, len(decisions))
	bindings := make([]*corev1.Binding, 0, len(decisions))
	next := state
	for i, d := range decisions {
		b, ok := d.(definition.Bind)
		if !ok {
			return nil, fmt.Errorf("decision %d is of unknown type %T", i, d)
		}
		if placed[b.Pod] {
			return nil, fmt.Errorf("decision %d places pod %s/%s more than once in the same call", i, b.Pod.Namespace, b.Pod.Name)
		}
		applied, err := definition.Apply(next, b)
		if err != nil {
			return nil, fmt.Errorf("decision %d (pod %s/%s on node %q): %w", i, b.Pod.Namespace, b.Pod.Name, b.Node, err)
		}
		binding, err := m.bindingOf(b, pods[b.Pod], keyKindsOf[b.Node])
		if err != nil {
			return nil, fmt.Errorf("decision %d (pod %s/%s on node %q): %w", i, b.Pod.Namespace, b.Pod.Name, b.Node, err)
		}
		next = applied
		placed[b.Pod] = true
		bindings = append(bindings, binding)
	}
	return bindings, nil
}

// bindingOf returns b as a Binding create, the same action kube-scheduler's default
// binder submits (prependPodBindingReactor). The adapters write the allocation to the
// Binding's annotations, which the reactor copies onto the Pod before the recorder sees
// it, so this run's record is written by the same reactor and recorder path as a
// kube-scheduler run's.
func (m *manager) bindingOf(b definition.Bind, pod *corev1.Pod, keyKinds map[string]string) (*corev1.Binding, error) {
	binding := &corev1.Binding{
		ObjectMeta: metav1.ObjectMeta{Namespace: b.Pod.Namespace, Name: b.Pod.Name},
		Target:     corev1.ObjectReference{Name: b.Node},
	}
	if err := m.resolver.WriteAllocation(binding, b.Allocation, keyKinds); err != nil {
		return nil, err
	}
	bound := pod.DeepCopy()
	if bound.Annotations == nil {
		bound.Annotations = make(map[string]string, len(binding.Annotations))
	}
	for k, v := range binding.Annotations {
		bound.Annotations[k] = v
	}
	read, err := m.resolver.Allocation(bound)
	if err != nil {
		return nil, fmt.Errorf("the adapters cannot read back the allocation they wrote: %w", err)
	}
	if read != b.Allocation {
		return nil, fmt.Errorf("the adapters wrote the allocation %v but read back %v from the Pod", b.Allocation, read)
	}
	return binding, nil
}

// buildClusterState reads the fake API server directly rather than through the informer
// cache, which may still lag behind the writes of the event just processed: the
// Scheduler must decide on the state as of now, not on a stale view of it. It also
// returns the Pods of the state by key.
func (m *manager) buildClusterState(ctx context.Context) (definition.ClusterState, map[definition.PodKey]*corev1.Pod, error) {
	podList, err := m.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return definition.ClusterState{}, nil, fmt.Errorf("failed to list pods: %w", err)
	}
	nodeList, err := m.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return definition.ClusterState{}, nil, fmt.Errorf("failed to list nodes: %w", err)
	}

	nodes, err := m.nodesOf(nodeList, podList)
	if err != nil {
		return definition.ClusterState{}, nil, err
	}
	pending, err := m.pendingPodsOf(podList)
	if err != nil {
		return definition.ClusterState{}, nil, err
	}
	pods := make(map[definition.PodKey]*corev1.Pod, len(podList.Items))
	for i := range podList.Items {
		p := &podList.Items[i]
		pods[definition.PodKey{Namespace: p.Namespace, Name: p.Name}] = p
	}
	return definition.ClusterState{
		Now:       clock.VirtualTime(),
		Pending:   pending,
		Nodes:     nodes,
		Completed: m.podRecorder.CompletedPods(),
		Adapters:  m.resolver.Adapters(),
	}, pods, nil
}

// pendingPodsOf returns the Pods with no node yet, in submission order, and fails the
// whole call if any one of them has a constraint between Pods (inter-pod affinity or
// anti-affinity, a topology spread constraint), which the scheduler port does not
// support: it must fail here instead of reaching a Scheduler with the constraint
// silently dropped, which would place the Pod somewhere kube-scheduler never would have
// and change what the record means.
func (m *manager) pendingPodsOf(podList *corev1.PodList) ([]definition.PendingPod, error) {
	type ordered struct {
		p     definition.PendingPod
		order uint64
	}
	var withOrder []ordered
	for i := range podList.Items {
		p := &podList.Items[i]
		if p.Spec.NodeName != "" || p.Status.Phase != corev1.PodPending || p.DeletionTimestamp != nil {
			continue
		}
		pending, err := m.pendingPodOf(p)
		if err != nil {
			return nil, err
		}
		// A Pod recorded by PodCreated (every Pod the fake API server has ever
		// accepted) always has a creation order; a Pending Pod with none is a
		// Recorder invariant broken, not a case to silently default order to 0 (which
		// would wrongly sort it first, ahead of every genuinely earlier submission).
		order, ok := m.podRecorder.CreationOrderOf(p)
		if !ok {
			return nil, fmt.Errorf("cluster.pendingPodsOf: pod %s has no recorded creation order", util.ResourceKeyOf(p))
		}
		withOrder = append(withOrder, ordered{p: pending, order: order})
	}
	sort.Slice(withOrder, func(i, j int) bool { return withOrder[i].order < withOrder[j].order })
	out := make([]definition.PendingPod, len(withOrder))
	for i, w := range withOrder {
		out[i] = w.p
	}
	return out, nil
}

func (m *manager) pendingPodOf(p *corev1.Pod) (definition.PendingPod, error) {
	if a := p.Spec.Affinity; a != nil && (a.PodAffinity != nil || a.PodAntiAffinity != nil) {
		return definition.PendingPod{}, fmt.Errorf("cluster.pendingPodOf: pod %s has an inter-pod affinity, which this scheduler port does not support", util.ResourceKeyOf(p))
	}
	if len(p.Spec.TopologySpreadConstraints) > 0 {
		return definition.PendingPod{}, fmt.Errorf("cluster.pendingPodOf: pod %s has a topology spread constraint, which this scheduler port does not support", util.ResourceKeyOf(p))
	}
	details, err := m.resolver.PodDetails(p)
	if err != nil {
		return definition.PendingPod{}, fmt.Errorf("cluster.pendingPodOf: pod %s: %w", util.ResourceKeyOf(p), err)
	}
	pending := definition.PendingPod{
		Key:          definition.PodKey{Namespace: p.Namespace, Name: p.Name},
		Request:      m.resolver.PodRequest(p),
		Details:      details,
		NodeSelector: p.Spec.NodeSelector,
		Tolerations:  p.Spec.Tolerations,
	}
	if p.Spec.Affinity != nil {
		pending.NodeAffinity = p.Spec.Affinity.NodeAffinity
	}
	return pending, nil
}

// nodesOf returns every Node, in name order, with its free resources computed from the
// Pods currently bound to it.
func (m *manager) nodesOf(nodeList *corev1.NodeList, podList *corev1.PodList) ([]definition.Node, error) {
	boundByNode := make(map[string][]*corev1.Pod)
	for i := range podList.Items {
		p := &podList.Items[i]
		if p.Spec.NodeName == "" {
			continue
		}
		boundByNode[p.Spec.NodeName] = append(boundByNode[p.Spec.NodeName], p)
	}
	nodes := make([]definition.Node, 0, len(nodeList.Items))
	for i := range nodeList.Items {
		n := &nodeList.Items[i]
		dn, err := m.nodeOf(n, boundByNode[n.Name])
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, dn)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Name < nodes[j].Name })
	return nodes, nil
}

func (m *manager) nodeOf(n *corev1.Node, boundPods []*corev1.Pod) (definition.Node, error) {
	resources, err := m.resolver.Node(n)
	if err != nil {
		return definition.Node{}, fmt.Errorf("cluster.nodeOf: %w", err)
	}
	free := resources.Capacity
	for _, p := range boundPods {
		allocation, err := m.resolver.Allocation(p)
		if err != nil {
			return definition.Node{}, fmt.Errorf("cluster.nodeOf: pod %s: %w", util.ResourceKeyOf(p), err)
		}
		free = free.Sub(m.resolver.PodRequest(p)).Sub(allocation)
	}
	return definition.Node{
		Name:          n.Name,
		Capacity:      resources.Capacity,
		Free:          free,
		FreePods:      int(resources.MaxPods) - len(boundPods),
		Labels:        n.Labels,
		Taints:        n.Spec.Taints,
		Unschedulable: n.Spec.Unschedulable,
		KeyKinds:      resources.KeyKinds,
	}, nil
}

// waitForInformerCaughtUp polls until the informer cache's Pods match apiPods exactly by
// namespace/name and ResourceVersion (units/U04.md "informer の cache が fake の API
// server に追いついたことで判定する"), the same poll shape as schedulerStateOf uses for
// the kube-scheduler path.
func (m *manager) waitForInformerCaughtUp(ctx context.Context, apiPods []corev1.Pod) error {
	interval := schedulerPollMinInterval
	for {
		cached, err := m.podManager.IndexedPods()
		if err != nil {
			return err
		}
		if podsCaughtUp(apiPods, cached) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the informer cache did not catch up with the fake API server: %w", ctx.Err())
		case <-time.After(interval):
		}
		interval = min(interval*2, schedulerPollMaxInterval)
	}
}

func podsCaughtUp(apiPods []corev1.Pod, cached []*corev1.Pod) bool {
	if len(apiPods) != len(cached) {
		return false
	}
	cachedByKey := make(map[string]*corev1.Pod, len(cached))
	for _, p := range cached {
		cachedByKey[util.ResourceKeyOf(p).String()] = p
	}
	for i := range apiPods {
		p := &apiPods[i]
		c, ok := cachedByKey[util.ResourceKeyOf(p).String()]
		if !ok || c.ResourceVersion != p.ResourceVersion {
			return false
		}
	}
	return true
}
