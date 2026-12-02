// Package adaptertest checks that a definition.Adapter keeps the promises evaluator
// relies on, so that every adapter's own tests (evaluator's fake ones, and the ones a
// caller writes) run the same check.
package adaptertest

import (
	"reflect"
	"slices"
	"sync"
	"sync/atomic"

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
func Check(t T, a definition.Adapter, cases ...Case) {
	t.Helper()
	if a.Kind() == "" {
		t.Errorf("Kind() is empty, want the name of what the adapter is for")
	}
	if first, second := a.Kind(), a.Kind(); first != second {
		t.Errorf("Kind() answers %q and then %q for the same call", first, second)
	}
	if !slices.Equal(a.OwnedResources(), a.OwnedResources()) {
		t.Errorf("OwnedResources() answers differently for the same call")
	}
	for i, c := range cases {
		checkCase(t, a, i, c)
	}
}

func checkCase(t T, a definition.Adapter, i int, c Case) {
	t.Helper()
	keys := answersAgree(t, i, "NodeKeys", func() (definition.Resources, error) { return a.NodeKeys(c.Node.DeepCopy()) })
	detail := answersAgree(t, i, "RequestDetail", func() (definition.RequestDetail, error) { return a.RequestDetail(c.Pod.DeepCopy()) })

	for _, name := range c.Allocation.Names() {
		if keys.Get(name) == 0 {
			t.Errorf("case %d: the allocation names %q, which NodeKeys of the node does not return", i, name)
		} else if c.Allocation.Get(name) > keys.Get(name) {
			t.Errorf("case %d: the allocation takes %d of %q, more than the node's capacity %d", i, c.Allocation.Get(name), name, keys.Get(name))
		}
	}
	if err := a.Satisfies(detail, c.Allocation); err != nil {
		t.Errorf("case %d: Satisfies does not accept the case's allocation: %v", i, err)
	}
	answersAgree(t, i, "Satisfies", func() (error, error) { return a.Satisfies(detail, c.Allocation), nil })

	written := answersAgree(t, i, "WriteAllocation", func() (map[string]string, error) {
		b := &corev1.Binding{}
		if err := a.WriteAllocation(b, c.Allocation); err != nil {
			return nil, err
		}
		return b.Annotations, nil
	})
	// The fake API server copies the Binding's annotations onto the Pod.
	bound := c.Pod.DeepCopy()
	if bound.Annotations == nil {
		bound.Annotations = map[string]string{}
	}
	for k, v := range written {
		bound.Annotations[k] = v
	}
	got, err := a.Allocation(bound)
	if err != nil {
		t.Errorf("case %d: Allocation of a Pod carrying the written allocation: %v", i, err)
	} else if got != c.Allocation {
		t.Errorf("case %d: Allocation returned %v after WriteAllocation wrote %v", i, got, c.Allocation)
	}
	answersAgree(t, i, "Allocation", func() (definition.Resources, error) { return a.Allocation(bound.DeepCopy()) })
}

// answersAgree calls fn serially twice, and from several goroutines at once, and
// reports through t if the answers are not all the same. It returns the first answer.
func answersAgree[V any](t T, i int, method string, fn func() (V, error)) V {
	t.Helper()
	first, firstErr := fn()
	if firstErr != nil {
		t.Errorf("case %d: %s: %v", i, method, firstErr)
	}
	same := func(v V, err error) bool {
		return reflect.DeepEqual(v, first) && (err == nil) == (firstErr == nil)
	}
	if v, err := fn(); !same(v, err) {
		t.Errorf("case %d: %s answers %v and then %v for the same input", i, method, first, v)
	}
	const callers = 8
	var mismatches atomic.Int64
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if v, err := fn(); !same(v, err) {
				mismatches.Add(1)
			}
		}()
	}
	wg.Wait()
	if n := mismatches.Load(); n > 0 {
		t.Errorf("case %d: %s answered differently in %d of %d concurrent calls", i, method, n, callers)
	}
	return first
}
