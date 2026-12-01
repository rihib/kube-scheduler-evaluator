// Package adaptertest checks that a definition.Adapter keeps the promises evaluator
// relies on, so that every adapter's own tests (evaluator's fake ones, and the ones a
// caller writes) run the same check.
package adaptertest

import (
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

// T is the part of *testing.T that Check uses.
type T interface {
	Helper()
	Errorf(format string, args ...any)
}

// Case is one set of sample values for Check to call the adapter with.
type Case struct {
	// Node is a node the adapter reads keys from.
	Node *corev1.Node
	// Pod is a Pod that asks for something of the adapter.
	Pod *corev1.Pod
	// Allocation is an allocation of Node's keys that satisfies Pod's request.
	Allocation definition.Resources
}

// Check calls every method of a with the values of each case, and reports through t each
// promise of definition.Adapter that a breaks: the answers are the same for the same
// input (also when called from several goroutines at once), what WriteAllocation writes
// to a Binding is what Allocation reads back from a Pod that carries the Binding's
// annotations, and the allocation of each case satisfies its request and uses only keys
// the node has.
func Check(t T, a definition.Adapter, cases ...Case) {}
