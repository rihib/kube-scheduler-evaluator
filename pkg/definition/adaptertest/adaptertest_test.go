package adaptertest

import (
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// recordingT collects what Check reports, instead of failing the test running it.
type recordingT struct{ messages []string }

func (r *recordingT) Helper() {}
func (r *recordingT) Errorf(format string, args ...any) {
	r.messages = append(r.messages, fmt.Sprintf(format, args...))
}

// cellAdapter is an adapter of an invented kind: a node's "cells" annotation says how
// many cells it has (keys "cell-<n>", 10 each), a Pod's "cells-wanted" annotation says
// how many units it needs, and the allocation is written to the "cells-given"
// annotation as "<key>=<units>,...". The flags break one promise each.
type cellAdapter struct {
	flipsAnswers    bool         // RequestDetail alternates between two answers
	losesAllocation bool         // WriteAllocation writes nothing
	emptyKind       bool         // Kind returns ""
	foreignKey      bool         // NodeKeys leaves out the key the case allocates
	calls           atomic.Int64 // counts RequestDetail calls
}

func (a *cellAdapter) Kind() string {
	if a.emptyKind {
		return ""
	}
	return "cell"
}
func (a *cellAdapter) OwnedResources() []string { return nil }

func (a *cellAdapter) NodeKeys(n *corev1.Node) (definition.Resources, error) {
	count, err := strconv.Atoi(n.Annotations["cells"])
	if err != nil {
		return definition.Resources{}, nil
	}
	m := map[string]int64{}
	for i := 0; i < count; i++ {
		if a.foreignKey && i == 0 {
			continue
		}
		m[fmt.Sprintf("cell-%d", i)] = 10
	}
	return definition.NewResources(m), nil
}

func (a *cellAdapter) RequestDetail(p *corev1.Pod) (definition.RequestDetail, error) {
	wanted, ok := p.Annotations["cells-wanted"]
	if !ok {
		return definition.RequestDetail{}, nil
	}
	n, err := strconv.Atoi(wanted)
	if err != nil {
		return definition.RequestDetail{}, err
	}
	if a.flipsAnswers && a.calls.Add(1)%2 == 0 {
		n++
	}
	return definition.NewRequestDetail(n)
}

func (a *cellAdapter) Allocation(p *corev1.Pod) (definition.Resources, error) {
	raw := p.Annotations["cells-given"]
	m := map[string]int64{}
	if raw != "" {
		for _, part := range strings.Split(raw, ",") {
			k, v, _ := strings.Cut(part, "=")
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return definition.Resources{}, err
			}
			m[k] = n
		}
	}
	return definition.NewResources(m), nil
}

func (a *cellAdapter) Satisfies(detail definition.RequestDetail, allocation definition.Resources) error {
	var want int64
	if !detail.IsZero() {
		var n int
		if err := detail.Decode(&n); err != nil {
			return err
		}
		want = int64(n)
	}
	var got int64
	for _, name := range allocation.Names() {
		got += allocation.Get(name)
	}
	if got != want {
		return fmt.Errorf("allocated %d, wanted %d", got, want)
	}
	return nil
}

func (a *cellAdapter) WriteAllocation(b *corev1.Binding, allocation definition.Resources) error {
	if a.losesAllocation {
		return nil
	}
	parts := []string{}
	for _, name := range allocation.Names() {
		parts = append(parts, fmt.Sprintf("%s=%d", name, allocation.Get(name)))
	}
	if b.Annotations == nil {
		b.Annotations = map[string]string{}
	}
	b.Annotations["cells-given"] = strings.Join(parts, ",")
	return nil
}

func sampleCase() Case {
	return Case{
		Node:       &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n", Annotations: map[string]string{"cells": "3"}}},
		Pod:        &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Annotations: map[string]string{"cells-wanted": "15"}}},
		Allocation: definition.NewResources(map[string]int64{"cell-0": 10, "cell-1": 5}),
	}
}

func TestCheck_AcceptsAnAdapterThatKeepsItsPromises(t *testing.T) {
	r := &recordingT{}
	Check(r, &cellAdapter{}, sampleCase())
	if len(r.messages) != 0 {
		t.Errorf("Check reported %v for a well-behaved adapter, want nothing", r.messages)
	}
}

func TestCheck_ReportsAnAdapterWhoseAnswersChangeForTheSameInput(t *testing.T) {
	r := &recordingT{}
	Check(r, &cellAdapter{flipsAnswers: true}, sampleCase())
	if len(r.messages) == 0 {
		t.Errorf("Check reported nothing for an adapter that answers differently each time")
	}
}

func TestCheck_ReportsAnAdapterWhoseAllocationDoesNotRoundTrip(t *testing.T) {
	r := &recordingT{}
	Check(r, &cellAdapter{losesAllocation: true}, sampleCase())
	if len(r.messages) == 0 {
		t.Errorf("Check reported nothing for an adapter whose WriteAllocation loses the allocation")
	}
}

func TestCheck_ReportsAnAdapterWithoutAKind(t *testing.T) {
	r := &recordingT{}
	Check(r, &cellAdapter{emptyKind: true}, sampleCase())
	if len(r.messages) == 0 {
		t.Errorf("Check reported nothing for an adapter with an empty Kind")
	}
}

func TestCheck_ReportsAnAllocationOfAKeyTheNodeDoesNotHave(t *testing.T) {
	r := &recordingT{}
	Check(r, &cellAdapter{foreignKey: true}, sampleCase())
	if len(r.messages) == 0 {
		t.Errorf("Check reported nothing for an allocation that names a key the node's NodeKeys lacks")
	}
}

func TestCheck_ReportsAnAllocationThatDoesNotSatisfyTheRequest(t *testing.T) {
	c := sampleCase()
	c.Allocation = definition.NewResources(map[string]int64{"cell-0": 10})
	r := &recordingT{}
	Check(r, &cellAdapter{}, c)
	if len(r.messages) == 0 {
		t.Errorf("Check reported nothing for an allocation of 10 against a request of 15")
	}
}
