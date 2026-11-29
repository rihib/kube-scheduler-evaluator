package definition

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Scheduler is the port evaluator uses to place Pods with something other than
// kube-scheduler (units/U04.md). New is called once at the start of each run (each
// Scenario iteration), through CustomSchedulerSpec.New, so a Scheduler's own state never
// carries over from the previous run.
type Scheduler interface {
	// Schedule decides what to do with the Pending Pods of s, given the cluster's state
	// as of one event (decisions.md "呼ぶ時機"). The caller validates every returned
	// Decision against the same state it handed to Schedule, and applies none of them if
	// any one does not pass (decisions.md "検証").
	Schedule(ctx context.Context, s ClusterState) ([]Decision, error)
}

// ClusterState is one snapshot of the cluster, as of one event. It belongs only to the
// call it was built for: nothing a Scheduler does to the values in it is read back by
// the caller, and the caller does not update it after handing it to Schedule.
type ClusterState struct {
	Now       time.Time      // the current virtual time
	Pending   []PendingPod   // Pods waiting to be placed, in submission order
	Nodes     []Node         // in name order
	Completed []CompletedPod // this run's completions so far, in completion order (never a Pod the scenario deleted)
}

// PodKey identifies a Pod by its namespace and name.
type PodKey struct {
	Namespace string
	Name      string
}

// PendingPod is a Pod waiting to be placed.
type PendingPod struct {
	Key         PodKey
	Request     Request
	SubmittedAt time.Time // the virtual time the Pod was submitted
}

// Request is a Pod's resource request. It is a comparable value (decisions.md: "要求の
// 形は比較できる値にする"), so a Scheduler can tell whether two requests have the same
// shape with ==.
type Request struct {
	MilliCPU    int64
	MemoryBytes int64
	GPUMilli    int64 // the share of one GPU this Pod asks for (1-1000); 0 if it asks for no GPU
	GPUCount    int   // the number of GPUs it asks for; 0 if it asks for no GPU
}

// Resources is a quantity of CPU, memory and GPU.
type Resources struct {
	MilliCPU    int64
	MemoryBytes int64
	GPUMilli    int64 // summed over every GPU of the node
}

// Node is one node's capacity and free resources, as of the ClusterState's snapshot.
type Node struct {
	Name     string
	Capacity Resources
	Free     Resources
	FreePods int   // how many more Pods this node can hold
	GPUs     []GPU // in index order
}

// GPU is the free share of one GPU slot of a Node.
type GPU struct {
	Index     int
	FreeMilli int64 // out of 1000 (decisions.md: "1 枚の容量は 1000 milli とする")
}

// CompletedPod is a Pod this run has completed (its execution duration elapsed), never
// one the scenario deleted.
type CompletedPod struct {
	Request    Request
	StartedAt  time.Time
	FinishedAt time.Time
}

// Decision is a closed sum type of what a Scheduler can decide (decisions.md: "決定は和
// 型にする"). Today it has one variant, Bind; preemption and time-scheduled decisions
// are out of scope (decisions.md "Out of Scope") and would add variants later.
type Decision interface {
	isDecision()
}

// Bind places Pod on Node, at the GPUs named by GPUIndexes (empty if Pod asks for no GPU).
type Bind struct {
	Pod        PodKey
	Node       string
	GPUIndexes []int
}

func (Bind) isDecision() {}

var (
	// ErrDoesNotFit is the error Place returns when r does not fit in n's free resources.
	ErrDoesNotFit = errors.New("definition: the request does not fit on the node")
	// ErrInvalidGPUIndexes is the error Place returns when gpuIndexes does not match r's
	// GPU request, or names a GPU index the node does not have.
	ErrInvalidGPUIndexes = errors.New("definition: the GPU indexes do not match the request")
)

// Place returns the Node that results from placing r at gpuIndexes on n, or an error if
// it does not fit. n itself is unchanged: Place is a pure function, so that a
// Scheduler's own placement decisions and the caller's validation of them
// (decisions.md "検証") always agree about what fits, because they call this same
// function.
//
// gpuIndexes must be empty when r.GPUCount is 0, and must otherwise name exactly
// r.GPUCount distinct GPUs that exist on n, each with at least r.GPUMilli free. Which
// GPUs to choose is a scheduling decision Place does not make.
func (n Node) Place(r Request, gpuIndexes []int) (Node, error) {
	if r.MilliCPU > n.Free.MilliCPU || r.MemoryBytes > n.Free.MemoryBytes {
		return Node{}, fmt.Errorf("definition.Node.Place: %w", ErrDoesNotFit)
	}
	if n.FreePods < 1 {
		return Node{}, fmt.Errorf("definition.Node.Place: %w: node %q has no free pod slots", ErrDoesNotFit, n.Name)
	}
	if r.GPUCount == 0 {
		if len(gpuIndexes) != 0 {
			return Node{}, fmt.Errorf("definition.Node.Place: %w: request asks for no GPU but gpuIndexes is %v", ErrInvalidGPUIndexes, gpuIndexes)
		}
		return n.placeCPUMemoryPods(r), nil
	}
	if len(gpuIndexes) != r.GPUCount {
		return Node{}, fmt.Errorf("definition.Node.Place: %w: request asks for %d GPUs but gpuIndexes is %v", ErrInvalidGPUIndexes, r.GPUCount, gpuIndexes)
	}

	gpuPositionByIndex := make(map[int]int, len(n.GPUs))
	for i, g := range n.GPUs {
		gpuPositionByIndex[g.Index] = i
	}
	newGPUs := append([]GPU(nil), n.GPUs...)
	seen := make(map[int]bool, len(gpuIndexes))
	for _, idx := range gpuIndexes {
		if seen[idx] {
			return Node{}, fmt.Errorf("definition.Node.Place: %w: GPU %d named more than once in %v", ErrInvalidGPUIndexes, idx, gpuIndexes)
		}
		seen[idx] = true
		pos, ok := gpuPositionByIndex[idx]
		if !ok {
			return Node{}, fmt.Errorf("definition.Node.Place: %w: node %q has no GPU %d", ErrInvalidGPUIndexes, n.Name, idx)
		}
		if newGPUs[pos].FreeMilli < r.GPUMilli {
			return Node{}, fmt.Errorf("definition.Node.Place: %w: GPU %d on node %q has %d free, request needs %d", ErrDoesNotFit, idx, n.Name, newGPUs[pos].FreeMilli, r.GPUMilli)
		}
		newGPUs[pos].FreeMilli -= r.GPUMilli
	}

	out := n.placeCPUMemoryPods(r)
	out.GPUs = newGPUs
	out.Free.GPUMilli -= r.GPUMilli * int64(len(gpuIndexes))
	return out, nil
}

// placeCPUMemoryPods applies r's CPU, memory and pod-count effect to n, leaving GPUs and
// Free.GPUMilli for the caller to set (Place's GPU branch overwrites them; the no-GPU
// branch leaves them as n's own, since nothing changed).
func (n Node) placeCPUMemoryPods(r Request) Node {
	out := n
	out.Free.MilliCPU -= r.MilliCPU
	out.Free.MemoryBytes -= r.MemoryBytes
	out.FreePods--
	return out
}
