package cluster

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/internal/clock"
	"github.com/pfnet/kube-scheduler-evaluator/internal/cluster/pod"
	"github.com/pfnet/kube-scheduler-evaluator/internal/util"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// runCustomSchedulerAndSettle asks the custom scheduler (CustomSchedulerSpec,
// units/U04.md) for its decisions on the state as of now, validates and applies them,
// and waits for the informer cache to catch up with the fake API server (decisions.md
// "落ち着いたかは...informer の cache が fake の API server に追いついたことで判定する").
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

// runCustomScheduler calls the custom scheduler once, validates every returned decision
// against the state it was handed, and applies none of them if any one does not pass
// (decisions.md "検証"). It does not wait for the informer to catch up; the caller does.
func (m *manager) runCustomScheduler(ctx context.Context) error {
	state, err := m.buildClusterState(ctx)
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

	binds, err := validateDecisions(state, decisions)
	if err != nil {
		return err
	}
	for _, b := range binds {
		if err := m.applyBind(ctx, b); err != nil {
			return fmt.Errorf("failed to apply the decision for pod %s/%s: %w", b.Pod.Namespace, b.Pod.Name, err)
		}
	}
	return nil
}

// validateDecisions checks every decision against state, in the order returned,
// updating a working copy of each named Node's free resources as it goes (so that two
// decisions placing on the same node in one call are checked against each other, not
// just against the original snapshot). It returns the Bind decisions once every one of
// them passes, or the first error, with nothing applied either way.
func validateDecisions(state definition.ClusterState, decisions []definition.Decision) ([]definition.Bind, error) {
	nodeByName := make(map[string]definition.Node, len(state.Nodes))
	for _, n := range state.Nodes {
		nodeByName[n.Name] = n
	}
	requestByKey := make(map[definition.PodKey]definition.Request, len(state.Pending))
	for _, p := range state.Pending {
		requestByKey[p.Key] = p.Request
	}

	placed := make(map[definition.PodKey]bool, len(decisions))
	binds := make([]definition.Bind, 0, len(decisions))
	for i, d := range decisions {
		b, ok := d.(definition.Bind)
		if !ok {
			return nil, fmt.Errorf("decision %d is of unknown type %T", i, d)
		}
		if placed[b.Pod] {
			return nil, fmt.Errorf("decision %d places pod %s/%s more than once in the same call", i, b.Pod.Namespace, b.Pod.Name)
		}
		req, ok := requestByKey[b.Pod]
		if !ok {
			return nil, fmt.Errorf("decision %d names pod %s/%s, which is not pending", i, b.Pod.Namespace, b.Pod.Name)
		}
		node, ok := nodeByName[b.Node]
		if !ok {
			return nil, fmt.Errorf("decision %d names node %q, which does not exist", i, b.Node)
		}
		placedNode, err := node.Place(req, b.GPUIndexes)
		if err != nil {
			return nil, fmt.Errorf("decision %d (pod %s/%s on node %q): %w", i, b.Pod.Namespace, b.Pod.Name, b.Node, err)
		}
		nodeByName[b.Node] = placedNode
		placed[b.Pod] = true
		binds = append(binds, b)
	}
	return binds, nil
}

// applyBind submits b as a Binding create, the same action kube-scheduler's default
// binder submits (prependPodBindingReactor). The GPU indexes it chose go in the
// Binding's annotations, which the reactor copies onto the Pod before the recorder sees
// it (decisions.md "gpu-index は、Binding の annotation に入れ、書き込みを 1 回にする"),
// so this run's record is written by the same reactor and recorder path as a
// kube-scheduler run's.
func (m *manager) applyBind(ctx context.Context, b definition.Bind) error {
	var annotations map[string]string
	if len(b.GPUIndexes) > 0 {
		strs := make([]string, len(b.GPUIndexes))
		for i, idx := range b.GPUIndexes {
			strs[i] = strconv.Itoa(idx)
		}
		annotations = map[string]string{pod.IndexAnnotationKey: strings.Join(strs, "-")}
	}
	binding := &corev1.Binding{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   b.Pod.Namespace,
			Name:        b.Pod.Name,
			Annotations: annotations,
		},
		Target: corev1.ObjectReference{Name: b.Node},
	}
	return m.client.CoreV1().Pods(b.Pod.Namespace).Bind(ctx, binding, metav1.CreateOptions{})
}

// buildClusterState reads the fake API server directly rather than through the informer
// cache, which may still lag behind the writes of the event just processed: the
// Scheduler must decide on the state as of now, not on a stale view of it.
func (m *manager) buildClusterState(ctx context.Context) (definition.ClusterState, error) {
	podList, err := m.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return definition.ClusterState{}, fmt.Errorf("failed to list pods: %w", err)
	}
	nodeList, err := m.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return definition.ClusterState{}, fmt.Errorf("failed to list nodes: %w", err)
	}

	nodes, err := m.nodesOf(nodeList, podList)
	if err != nil {
		return definition.ClusterState{}, err
	}
	pending, err := m.pendingPodsOf(podList)
	if err != nil {
		return definition.ClusterState{}, err
	}
	return definition.ClusterState{
		Now:       clock.VirtualTime(),
		Pending:   pending,
		Nodes:     nodes,
		Completed: m.podRecorder.CompletedPods(),
	}, nil
}

// pendingPodsOf returns the Pods with no node yet, in submission order
// (units/U04.md ClusterState.Pending "待機中の Pod（投入の順）"), and fails the whole
// call if any one of them asks for a resource or constraint this port does not
// understand (decisions.md "呼ぶ前にエラーにする").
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
		req, err := pod.RequestOf(p)
		if err != nil {
			return nil, err
		}
		key := util.ResourceKeyOf(p)
		order, _ := m.podRecorder.CreationOrderOf(p)
		submittedAt, _ := m.podRecorder.SubmittedAtOf(key)
		withOrder = append(withOrder, ordered{
			p: definition.PendingPod{
				Key:         definition.PodKey{Namespace: p.Namespace, Name: p.Name},
				Request:     req,
				SubmittedAt: submittedAt,
			},
			order: order,
		})
	}
	sort.Slice(withOrder, func(i, j int) bool { return withOrder[i].order < withOrder[j].order })
	out := make([]definition.PendingPod, len(withOrder))
	for i, w := range withOrder {
		out[i] = w.p
	}
	return out, nil
}

// nodesOf returns every Node, in name order (units/U04.md ClusterState.Nodes), with its
// free resources computed from the Pods currently bound to it.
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
		dn, err := nodeOf(n, boundByNode[n.Name])
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, dn)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Name < nodes[j].Name })
	return nodes, nil
}

func nodeOf(n *corev1.Node, boundPods []*corev1.Pod) (definition.Node, error) {
	cpu := n.Status.Allocatable[corev1.ResourceCPU]
	mem := n.Status.Allocatable[corev1.ResourceMemory]
	podsCap := n.Status.Allocatable[corev1.ResourcePods]

	gpuCapacity, err := pod.NodeGPUCapacityOf(n.GetAnnotations())
	if err != nil {
		return definition.Node{}, fmt.Errorf("cluster.nodeOf: %w", err)
	}
	gpuFree := make(map[int]int64, len(gpuCapacity))
	for key, value := range gpuCapacity {
		idx, convErr := strconv.Atoi(strings.TrimPrefix(key, "gpu-"))
		if convErr != nil {
			return definition.Node{}, fmt.Errorf("cluster.nodeOf: invalid gpu capacity key %q on node %q", key, n.Name)
		}
		milli, convErr := strconv.ParseInt(value, 10, 64)
		if convErr != nil {
			return definition.Node{}, fmt.Errorf("cluster.nodeOf: invalid gpu capacity value %q on node %q", value, n.Name)
		}
		gpuFree[idx] = milli
	}

	var usedCPU, usedMem int64
	for _, p := range boundPods {
		req, err := pod.RequestOf(p)
		if err != nil {
			return definition.Node{}, fmt.Errorf("cluster.nodeOf: %w", err)
		}
		usedCPU += req.MilliCPU
		usedMem += req.MemoryBytes
		alloc, err := pod.PodGPUAllocationOf(p.GetAnnotations())
		if err != nil {
			return definition.Node{}, fmt.Errorf("cluster.nodeOf: %w", err)
		}
		for idx, milli := range alloc {
			gpuFree[idx] -= milli
		}
	}

	indexes := make([]int, 0, len(gpuFree))
	for idx := range gpuFree {
		indexes = append(indexes, idx)
	}
	sort.Ints(indexes)
	gpus := make([]definition.GPU, 0, len(indexes))
	var totalGPUFree int64
	for _, idx := range indexes {
		gpus = append(gpus, definition.GPU{Index: idx, FreeMilli: gpuFree[idx]})
		totalGPUFree += gpuFree[idx]
	}

	return definition.Node{
		Name: n.Name,
		Capacity: definition.Resources{
			MilliCPU:    cpu.MilliValue(),
			MemoryBytes: mem.Value(),
		},
		Free: definition.Resources{
			MilliCPU:    cpu.MilliValue() - usedCPU,
			MemoryBytes: mem.Value() - usedMem,
			GPUMilli:    totalGPUFree,
		},
		FreePods: int(podsCap.Value()) - len(boundPods),
		GPUs:     gpus,
	}, nil
}

// waitForInformerCaughtUp polls until the informer cache's Pods match apiPods exactly by
// namespace/name and ResourceVersion (decisions.md "informer の cache が fake の API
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
