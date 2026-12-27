package pod

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/internal/clock"
	"github.com/pfnet/kube-scheduler-evaluator/internal/consts"
	"github.com/pfnet/kube-scheduler-evaluator/internal/metric"
	metricpoint "github.com/pfnet/kube-scheduler-evaluator/internal/metric/point"
	"github.com/pfnet/kube-scheduler-evaluator/internal/record"
	"github.com/pfnet/kube-scheduler-evaluator/internal/util"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	resourcehelper "k8s.io/component-helpers/resource"

	"github.com/pfnet/kube-scheduler-evaluator/internal/resource"
)

// Recorder records the transitions of Pods in internal mode.
//
// The reactors of the fake API server call it synchronously when they accept a change of a Pod.
// The virtual clock only advances after the scheduler has finished reacting to an event,
// so every transition gets the virtual time of the event that caused it,
// regardless of how long the scheduler or the informers take in real time.
//
// A Recorder is created fresh for each run, together with the fake API server its
// reactors are registered on (cluster.manager.resetFakeCluster), so that state such as
// tasksCreated and deletionKinds does not leak from one run into the next.
type Recorder struct {
	consts         consts.Consts
	metricManager  metric.Manager
	scheduledAtMap *scheduledAtMapper
	recordManager  record.Manager
	resolver       *resource.Resolver

	mu                 sync.Mutex
	runCtx             context.Context // carries the log attributes of the current run
	creationOrder      map[string]uint64
	nextOrder          uint64
	tasksCreated       map[string]types.UID      // task_id -> the UID of the object it names, of tasks that already have a recorded instance
	jobsCreated        map[string]types.UID      // job_id -> the UID of the object it names, of the jobs of those tasks
	jobs               map[types.UID]job         // ReplicaSet UID -> its job, of the ReplicaSets the fake API server has stored
	deletionKinds      map[string]deletionKind   // pod keys whose next deletion is a "complete" or a "reject", not a "delete"
	firstErr           error                     // the first error held while recording (a bound Pod's allocation, an id that names two objects, a request detail, a completion), if any
	nodes              map[string]nodeKeys       // the adapter keys of each registered node
	heldAllocations    map[string]heldAllocation // pod key -> the allocation the Pod holds on its node, until it is deleted
	nodeUsed           map[string]definition.Resources
	collectCompletions bool                      // whether to build up completedPods (true only for a CustomSchedulerSpec run, cluster.manager.resetFakeCluster)
	completedPods      []definition.CompletedPod // this run's completions so far, in completion order
}

type job struct {
	id  string
	uid types.UID
}

// nodeKeys is the adapter keys of one node, which the Recorder checks allocations against.
type nodeKeys struct {
	capacity definition.Resources // only the adapters' keys
	kinds    map[string]string
}

// heldAllocation is the allocation of the adapters' keys a bound Pod holds on a node.
type heldAllocation struct {
	node       string
	allocation definition.Resources
}

func NewRecorder(c consts.Consts, metricManager metric.Manager, recordManager record.Manager, resolver *resource.Resolver, collectCompletions bool) *Recorder {
	return &Recorder{
		consts:             c,
		metricManager:      metricManager,
		scheduledAtMap:     newScheduledAtMapper(),
		recordManager:      recordManager,
		resolver:           resolver,
		nodes:              make(map[string]nodeKeys),
		heldAllocations:    make(map[string]heldAllocation),
		nodeUsed:           make(map[string]definition.Resources),
		runCtx:             context.Background(),
		creationOrder:      make(map[string]uint64),
		tasksCreated:       make(map[string]types.UID),
		jobsCreated:        make(map[string]types.UID),
		jobs:               make(map[types.UID]job),
		deletionKinds:      make(map[string]deletionKind),
		collectCompletions: collectCompletions,
	}
}

type deletionKind int

const (
	deletionPlain deletionKind = iota
	deletionComplete
	deletionReject
)

// MarkCompletion marks that the next deletion of the Pod identified by key is a
// "complete" (research.md section 11.5), not a "delete". PodDeleted consumes the mark.
func (r *Recorder) MarkCompletion(key *util.ResourceKey) {
	r.markDeletion(key, deletionComplete)
}

func (r *Recorder) MarkRejection(key *util.ResourceKey) {
	r.markDeletion(key, deletionReject)
}

func (r *Recorder) markDeletion(key *util.ResourceKey, kind deletionKind) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deletionKinds[key.String()] = kind
}

func (r *Recorder) consumeDeletionKind(key *util.ResourceKey) deletionKind {
	r.mu.Lock()
	defer r.mu.Unlock()
	kind := r.deletionKinds[key.String()]
	delete(r.deletionKinds, key.String())
	return kind
}

// setRunContext sets the context whose log attributes (scenario and iteration) the records carry.
func (r *Recorder) setRunContext(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runCtx = ctx
}

func (r *Recorder) logContext() context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.runCtx
}

// ReplicaSetCreated is called after the fake API server has stored a new ReplicaSet. The
// ReplicaSet is the task of its Pod, and its job is the object that controls it, so that
// ReplicaSets with the same controller are the tasks of one job. The controller does not
// have to exist in the fake API server: only the owner reference is read. A ReplicaSet
// that nothing controls is a job of its own.
func (r *Recorder) ReplicaSetCreated(rs *appsv1.ReplicaSet) {
	j := job{id: recordID(rs.Namespace, rs.Name), uid: rs.UID}
	if controller := metav1.GetControllerOf(rs); controller != nil {
		j = job{id: recordID(rs.Namespace, controller.Name), uid: controller.UID}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobs[rs.UID] = j
}

// recordID is the task_id or job_id of the object with this namespace and name.
func recordID(namespace, name string) string {
	return namespace + "/" + name
}

// PodCreated is called after the fake API server has stored a new Pod.
func (r *Recorder) PodCreated(pod *corev1.Pod) {
	key := util.ResourceKeyOf(pod).String()
	r.mu.Lock()
	r.creationOrder[key] = r.nextOrder
	r.nextOrder++
	r.mu.Unlock()
	recordPodVirtualTime(
		r.logContext(), metricpoint.VirtualCreatedAt, pod,
		clock.VirtualTime(), time.Now(), r.consts, r.metricManager,
	)
	r.recordTaskCreation(pod)
}

// recordTaskCreation records create_task for a task's first instance, or recreate for
// a later one (research.md section 11.1.1). The task is the Pod's owning ReplicaSet: a Pod
// without one is not part of the evaluation model and is skipped.
func (r *Recorder) recordTaskCreation(pod *corev1.Pod) {
	if r.recordManager == nil {
		return
	}
	ownerRef := metav1.GetControllerOf(pod)
	if ownerRef == nil {
		return
	}
	taskID := recordID(pod.Namespace, ownerRef.Name)
	instanceID := string(pod.UID)

	r.mu.Lock()
	j, ok := r.jobs[ownerRef.UID]
	if !ok {
		// A Pod whose controller is not a ReplicaSet the fake API server stored: its
		// controller is a job of its own.
		j = job{id: taskID, uid: ownerRef.UID}
	}
	seen, taskErr := claimID(r.tasksCreated, taskID, ownerRef.UID)
	_, jobErr := claimID(r.jobsCreated, j.id, j.uid)
	r.mu.Unlock()

	if err := errors.Join(taskErr, jobErr); err != nil {
		r.holdErr(fmt.Errorf("pod.Recorder.recordTaskCreation: %w", err))
		slog.ErrorContext(r.logContext(), "pod.Recorder.recordTaskCreation: the record cannot tell two objects apart", "pod", util.ResourceKeyOf(pod), "error", err)
	}
	if seen {
		r.recordManager.Recreate(taskID, instanceID)
		return
	}
	r.recordManager.CreateTask(taskID, instanceID, r.taskImmutableOf(pod, j.id))
}

// claimID marks id as naming the object with this UID in claimed, and reports whether id
// was already there. It is an error for id to already name another object.
func claimID(claimed map[string]types.UID, id string, uid types.UID) (seen bool, err error) {
	prev, seen := claimed[id]
	if !seen {
		claimed[id] = uid
		return false, nil
	}
	if prev != uid {
		return true, fmt.Errorf("the id %q names two objects, with the UIDs %q and %q: give each one a namespace and name of its own", id, prev, uid)
	}
	return true, nil
}

// taskImmutableOf maps a Pod's spec to the task's immutable state (research.md section
// 10.2). jobID is a parameter rather than derived from pod here: it comes from the
// ReplicaSet that controls the Pod, which the Pod itself does not carry.
func (r *Recorder) taskImmutableOf(pod *corev1.Pod, jobID string) record.TaskImmutable {
	var priority int32
	if pod.Spec.Priority != nil {
		priority = *pod.Spec.Priority
	}
	var constraint map[string]string
	if len(pod.Spec.NodeSelector) > 0 {
		constraint = make(map[string]string, len(pod.Spec.NodeSelector))
		for k, v := range pod.Spec.NodeSelector {
			constraint[k] = v
		}
	}
	detail, err := r.resolver.RecordRequestDetail(pod)
	if err != nil {
		r.holdErr(fmt.Errorf("pod.Recorder.taskImmutableOf: %w", err))
		slog.ErrorContext(r.logContext(), "pod.Recorder.taskImmutableOf: failed to read the Pod's request detail", "pod", util.ResourceKeyOf(pod), "error", err)
	}
	return record.TaskImmutable{
		Owner:               "", // Kubernetes has no attribute for this (research.md section 10.2).
		Group:               pod.Namespace,
		JobID:               jobID,
		ResourceRequest:     resourceMapOf(resourcehelper.PodRequests(pod, resource.PodResourcesOptions)),
		ResourceLimit:       resourceMapOf(resourcehelper.PodLimits(pod, resource.PodResourcesOptions)),
		RequestDetail:       detail,
		PlacementConstraint: constraint,
		Priority:            priority,
	}
}

// resourceMapOf renders a resource list as the record's string-keyed map, or nil when
// the Pod asks for nothing.
func resourceMapOf(list corev1.ResourceList) map[string]string {
	if len(list) == 0 {
		return nil
	}
	m := make(map[string]string, len(list))
	for name, qty := range list {
		m[string(name)] = qty.String()
	}
	return m
}

// PodScheduled is called after the fake API server has bound a Pod to a node.
//
// If the Pod's allocation cannot be read, or is not one the node's adapter keys can hold
// or the Pod's request accepts, PodScheduled does not return the error to its caller (the
// binding reactor): returning it there would make kube-scheduler treat the bind as a
// retryable failure and keep retrying it instead of surfacing anything, so the first such
// error is held and logged instead, for Err to report once the run ends. The same
// "hold the first failure, surface it at the end" shape record.Manager uses for a write
// failure (writeErr, internal/record/record.go). The Pod is still recorded as bound, with
// the allocation that could be read (none if it could not be read at all), which is fine
// because Err failing the run at StopCluster makes the whole record untrusted anyway.
func (r *Recorder) PodScheduled(pod *corev1.Pod) {
	allocated, err := r.allocatedResourceOf(pod)
	ctx := r.logContext()
	if err != nil {
		r.holdErr(fmt.Errorf("pod.Recorder.PodScheduled: %w", err))
		slog.ErrorContext(ctx, "pod.Recorder.PodScheduled: the Pod's allocation is not valid", "pod", util.ResourceKeyOf(pod), "error", err)
	}
	virtualScheduledAt := clock.VirtualTime()
	if exist := r.scheduledAtMap.set(util.ResourceKeyOf(pod), virtualScheduledAt); exist {
		slog.WarnContext(ctx, "pod already has virtualScheduledAt in scheduledAtMap", "pod", util.ResourceKeyOf(pod))
	}
	recordPodVirtualTime(
		ctx, metricpoint.VirtualScheduledAt, pod,
		virtualScheduledAt, time.Now(), r.consts, r.metricManager,
	)
	if r.recordManager != nil {
		if ownerRef := metav1.GetControllerOf(pod); ownerRef != nil {
			r.recordManager.Bind(recordID(pod.Namespace, ownerRef.Name), string(pod.UID), pod.Spec.NodeName, allocated)
		}
	}
}

// NodeRegistered tells the Recorder the adapter keys of a node the fake API server has
// stored, which the allocations of the Pods bound to it are checked against.
func (r *Recorder) NodeRegistered(name string, n resource.Node) {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := map[string]int64{}
	for key := range n.KeyKinds {
		keys[key] = n.Capacity.Get(key)
	}
	r.nodes[name] = nodeKeys{capacity: definition.NewResources(keys), kinds: n.KeyKinds}
	delete(r.nodeUsed, name)
}

// NodeDeregistered tells the Recorder a node was deleted.
func (r *Recorder) NodeDeregistered(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.nodes, name)
	delete(r.nodeUsed, name)
}

func (r *Recorder) holdErr(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.firstErr == nil {
		r.firstErr = err
	}
}

// Err returns the first error PodScheduled, recordTaskCreation, taskImmutableOf or
// recordCompletion held, if any. cluster.StopCluster checks it once a run ends, so a run that hit an annotation it
// could not parse, or an allocation that does not hold, fails instead of reporting
// success with an incomplete record.
func (r *Recorder) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.firstErr
}

// allocatedResourceOf returns the resources a bound Pod holds on its node
// (research.md section 10.5's allocated_resource, keyed by instance_id): its request as
// kube-scheduler computes it (the sum over the regular containers, or the largest init
// container if that is bigger, plus the Pod's overhead), and the allocation of the
// adapters' keys. It also checks, for every key of the allocation, that all the Pods on
// the node together hold no more than the node's capacity, and that the allocation
// satisfies the Pod's request, whichever scheduler placed the Pod.
//
// An instance's allocation does not change after it is assigned a node (evaluator never
// resizes a running Pod), so the request at bind time is its allocation for the whole run.
func (r *Recorder) allocatedResourceOf(pod *corev1.Pod) (map[string]string, error) {
	allocated, err := r.resolver.RecordAllocation(pod)
	if err != nil {
		return nil, fmt.Errorf("pod.allocatedResourceOf: %w", err)
	}
	allocation, err := r.resolver.Allocation(pod)
	if err != nil {
		return nil, fmt.Errorf("pod.allocatedResourceOf: %w", err)
	}
	if err := r.holdAllocation(pod, allocation); err != nil {
		return allocated, fmt.Errorf("pod.allocatedResourceOf: %w", err)
	}
	return allocated, nil
}

func (r *Recorder) holdAllocation(pod *corev1.Pod, allocation definition.Resources) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	node := pod.Spec.NodeName
	keys, known := r.nodes[node]
	if !known {
		// A node the Recorder was not told about carries no adapter key, so there is
		// nothing to check an allocation against; any allocation of its own is wrong.
		keys = nodeKeys{}
	}
	if err := r.resolver.Satisfies(pod, allocation, keys.kinds); err != nil {
		return fmt.Errorf("pod %s on node %q: %w", util.ResourceKeyOf(pod), node, err)
	}
	if name, over := r.nodeUsed[node].Add(allocation).FirstExceeding(keys.capacity); over {
		return fmt.Errorf("pod %s on node %q: the Pods bound there hold %d of %q, more than its capacity %d",
			util.ResourceKeyOf(pod), node, r.nodeUsed[node].Add(allocation).Get(name), name, keys.capacity.Get(name))
	}
	r.nodeUsed[node] = r.nodeUsed[node].Add(allocation)
	r.heldAllocations[util.ResourceKeyOf(pod).String()] = heldAllocation{node: node, allocation: allocation}
	return nil
}

func (r *Recorder) releaseAllocation(key *util.ResourceKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	held, ok := r.heldAllocations[key.String()]
	if !ok {
		return
	}
	delete(r.heldAllocations, key.String())
	if used, ok := r.nodeUsed[held.node]; ok {
		r.nodeUsed[held.node] = used.Sub(held.allocation)
	}
}

// PodDeleted is called after the fake API server has deleted a Pod.
func (r *Recorder) PodDeleted(pod *corev1.Pod) {
	ctx := r.logContext()
	key := util.ResourceKeyOf(pod)
	// Read scheduledAt before deleting it from the map: a real completion needs it below
	// as the CompletedPod's StartedAt.
	scheduledAt, hadScheduledAt := r.scheduledAtMap.get(key)
	kind := r.consumeDeletionKind(key)
	if exist := r.scheduledAtMap.delete(key); !exist && kind != deletionReject {
		slog.WarnContext(ctx, "pod.Recorder.PodDeleted: pod not found in scheduledAtMap", "pod", key)
	}
	r.mu.Lock()
	delete(r.creationOrder, key.String())
	r.mu.Unlock()
	r.releaseAllocation(key)
	virtualDeletedAt := clock.VirtualTime()
	recordPodVirtualTime(
		ctx, metricpoint.VirtualDeletedAt, pod,
		virtualDeletedAt, time.Now(), r.consts, r.metricManager,
	)
	if r.recordManager != nil {
		if ownerRef := metav1.GetControllerOf(pod); ownerRef != nil {
			taskID, instanceID := recordID(pod.Namespace, ownerRef.Name), string(pod.UID)
			switch kind {
			case deletionReject:
				r.recordManager.Reject(taskID, instanceID)
			case deletionComplete:
				r.recordManager.Complete(taskID, instanceID)
				// Only a CustomSchedulerSpec run's Scheduler ever reads
				// ClusterState.Completed, so a kube-scheduler run does not pay for
				// reading the adapters' request detail of every completed Pod.
				if r.collectCompletions {
					r.recordCompletion(pod, scheduledAt, hadScheduledAt, virtualDeletedAt, ctx)
				}
			default:
				r.recordManager.Delete(taskID, instanceID)
			}
		}
	}
}

// recordCompletion appends pod to this run's completed Pods. Both failure cases below
// are a Recorder invariant broken (a Pod marked complete with no recorded scheduledAt, or
// a request detail an adapter cannot read), not a possibility a well-formed run can hit.
// The first failure is held for Err to report at StopCluster (see holdErr), instead of
// silently handing a Scheduler fewer completions than actually happened.
func (r *Recorder) recordCompletion(pod *corev1.Pod, startedAt time.Time, hadStartedAt bool, finishedAt time.Time, ctx context.Context) {
	if !hadStartedAt {
		err := fmt.Errorf("pod.Recorder.recordCompletion: pod %s has no recorded scheduledAt", util.ResourceKeyOf(pod))
		r.holdErr(err)
		slog.ErrorContext(ctx, "pod.Recorder.recordCompletion: pod had no scheduledAt", "pod", util.ResourceKeyOf(pod))
		return
	}
	cp, err := r.completedPodOf(pod, startedAt, finishedAt)
	if err != nil {
		wrapped := fmt.Errorf("pod.Recorder.recordCompletion: %w", err)
		r.holdErr(wrapped)
		slog.ErrorContext(ctx, "pod.Recorder.recordCompletion: failed to compute the completed pod's request", "pod", util.ResourceKeyOf(pod), "error", err)
		return
	}
	r.mu.Lock()
	r.completedPods = append(r.completedPods, cp)
	r.mu.Unlock()
}

// CompletedPods returns this run's completions so far, in completion order
// The caller must not mutate the returned slice.
func (r *Recorder) CompletedPods() []definition.CompletedPod {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]definition.CompletedPod, len(r.completedPods))
	copy(out, r.completedPods)
	return out
}

// CreationOrderOf returns the position of the Pod among the Pods created through the
// fake API server.
func (r *Recorder) CreationOrderOf(pod *corev1.Pod) (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	order, ok := r.creationOrder[util.ResourceKeyOf(pod).String()]
	return order, ok
}
