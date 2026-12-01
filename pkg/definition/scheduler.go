package definition

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// Scheduler is the port evaluator uses to place Pods with something other than
// kube-scheduler. New is called once at the start of each run (each Scenario
// iteration), through CustomSchedulerSpec.New, so a Scheduler's own state never carries
// over from the previous run.
type Scheduler interface {
	// Schedule decides what to do with the Pending Pods of s, given the cluster's state
	// as of one event. The caller validates the returned Decisions by applying them in
	// order to the same state it handed to Schedule with Apply, and applies none of them
	// if any one does not pass.
	Schedule(ctx context.Context, s ClusterState) ([]Decision, error)
}

// ClusterState is one snapshot of the cluster, as of one event. It is an immutable
// value: nothing in it is changed after it is built, and Apply returns a new one instead
// of changing it. Schedulers must treat the slices and maps in it as read-only too.
type ClusterState struct {
	Now       time.Time      // the current virtual time
	Pending   []PendingPod   // Pods waiting to be placed, in submission order
	Nodes     []Node         // in name order
	Completed []CompletedPod // this run's completions so far, in completion order (never a Pod the scenario deleted)
	// Adapters are the adapters of the run. Apply asks them whether an allocation
	// satisfies a Pod's request detail.
	Adapters []Adapter
}

// PodKey identifies a Pod by its namespace and name.
type PodKey struct {
	Namespace string
	Name      string
}

// PendingPod is a Pod waiting to be placed.
type PendingPod struct {
	Key PodKey
	// Request is what the Pod asks for of the resources Kubernetes itself knows
	// (resourcehelper.PodRequests), without the resources an adapter takes over.
	Request Resources
	// Details are the request details the adapters read from the Pod, keyed by the
	// adapter's Kind. An adapter that read nothing has no entry. A RequestDetail is
	// comparable, so a scheduler can tell whether two Pods ask for the same shape.
	Details map[string]RequestDetail
	// NodeSelector, NodeAffinity and Tolerations are the Pod's constraints that one
	// node alone decides. Apply checks them the way kube-scheduler's NodeAffinity,
	// TaintToleration and NodeUnschedulable plugins do.
	NodeSelector map[string]string
	NodeAffinity *corev1.NodeAffinity
	Tolerations  []corev1.Toleration
}

// Node is one node's capacity and free resources, as of the ClusterState's snapshot.
type Node struct {
	Name string
	// Capacity is the node's allocatable resources, plus the keys the adapters read
	// from the node (the keys of one adapter are listed in KeyKinds).
	Capacity Resources
	Free     Resources
	FreePods int // how many more Pods this node can hold

	Labels        map[string]string
	Taints        []corev1.Taint
	Unschedulable bool

	// KeyKinds maps each adapter key of the node to the Kind of the adapter that
	// reads it. A Bind's Allocation may only name these keys.
	KeyKinds map[string]string
}

// CompletedPod is a Pod this run has completed (its execution duration elapsed), never
// one the scenario deleted.
type CompletedPod struct {
	Request    Resources
	Details    map[string]RequestDetail
	StartedAt  time.Time
	FinishedAt time.Time
}

// NewNode returns a Node with nothing placed on it: Free equals capacity.
func NewNode(name string, capacity Resources, freePods int, keyKinds map[string]string) Node {
	return Node{}
}

// NewClusterState returns a ClusterState of the given adapters, nodes (in name order) and
// pending Pods (in submission order), at virtual time zero with nothing completed.
func NewClusterState(adapters []Adapter, nodes []Node, pending []PendingPod) ClusterState {
	return ClusterState{}
}

// Decision is a closed sum type of what a Scheduler can decide. Today it has one
// variant, Bind; preemption and time-scheduled decisions would add variants, and a
// branch to Apply.
type Decision interface {
	isDecision()
}

// Bind places Pod on Node. Allocation says which adapter keys of the node the Pod takes
// and how much of each (empty if no adapter reads a request from the Pod).
type Bind struct {
	Pod        PodKey
	Node       string
	Allocation Resources
}

func (Bind) isDecision() {}

var (
	// ErrDoesNotFit is the error Apply returns when the Pod cannot be placed on the
	// node (not enough free resources or Pod slots, or a placement constraint the node
	// does not meet) although another node might take it.
	ErrDoesNotFit = errors.New("definition: the pod does not fit on the node")
	// ErrInvalidDecision is the error Apply returns when the decision itself is wrong:
	// it names a Pod that is not pending or a node that does not exist, an allocation
	// of a key the node does not have, or an allocation that does not satisfy the
	// Pod's request.
	ErrInvalidDecision = errors.New("definition: the decision is invalid")
)

// Apply returns the state that results from applying d to s, or an error if it cannot
// be applied. s itself is unchanged: Apply is a pure function, so that a Scheduler's
// own checks of what fits and the caller's validation of its decisions always agree,
// because both call this same function.
func Apply(s ClusterState, d Decision) (ClusterState, error) {
	return ClusterState{}, nil
}
