// Package resource reads what the evaluator needs to know about resources from the
// Nodes and Pods of the fake API server: the resources Kubernetes itself knows (a
// "name → quantity" list, summed the way kube-scheduler does), and whatever the
// Scenario's adapters read on top of them. It is the one place that calls the adapters
// to build the values of the cluster state and of the transition record, so that
// the two cannot disagree.
package resource

import (
	"encoding/json"
	"fmt"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	resourcehelper "k8s.io/component-helpers/resource"
)

// PodResourcesOptions makes resourcehelper compute a Pod's resources the way
// kube-scheduler does for the node it is placed on (scheduler/framework.NodeInfo's
// calculateResource), under the settings of the Kubernetes that evaluator runs: Pod-level
// resources are not used (SkipPodLevelResources), and a running Pod's size is never
// changed (UseStatusResources stays false, so the spec, not the status, is authoritative).
var PodResourcesOptions = resourcehelper.PodResourcesOptions{SkipPodLevelResources: true}

// Resolver reads the resources of Nodes and Pods through a fixed set of adapters.
type Resolver struct {
	adapters []definition.Adapter
	owned    map[string]struct{}
	// recordDetail is false only for the stand-in adapter used when the Scenario passes
	// none: such a run's record has no request_detail.
	recordDetail bool
}

// NewResolver returns the Resolver of adapters. With none, it uses the stand-in adapter
// for the annotation format evaluator understood before callers passed adapters. It
// fails if two adapters have the same Kind, or one has no Kind.
func NewResolver(adapters []definition.Adapter) (*Resolver, error) {
	recordDetail := true
	if len(adapters) == 0 {
		adapters = []definition.Adapter{NewAnnotationAdapter()}
		recordDetail = false
	}
	r := &Resolver{adapters: adapters, owned: map[string]struct{}{}, recordDetail: recordDetail}
	kinds := map[string]struct{}{}
	for _, a := range adapters {
		kind := a.Kind()
		if kind == "" {
			return nil, fmt.Errorf("resource.NewResolver: an adapter has no Kind")
		}
		if _, dup := kinds[kind]; dup {
			return nil, fmt.Errorf("resource.NewResolver: two adapters have the Kind %q", kind)
		}
		kinds[kind] = struct{}{}
		for _, name := range a.OwnedResources() {
			if other, taken := r.ownerOf(name); taken {
				return nil, fmt.Errorf("resource.NewResolver: the resource %q is taken over by both the %q and the %q adapter", name, other, kind)
			}
			r.owned[name] = struct{}{}
		}
	}
	return r, nil
}

func (r *Resolver) ownerOf(name string) (string, bool) {
	if _, ok := r.owned[name]; !ok {
		return "", false
	}
	for _, a := range r.adapters {
		for _, n := range a.OwnedResources() {
			if n == name {
				return a.Kind(), true
			}
		}
	}
	return "", false
}

// Adapters returns the adapters of the run.
func (r *Resolver) Adapters() []definition.Adapter { return r.adapters }

// Node is what a Node contributes to the cluster state and to the record.
type Node struct {
	// Capacity is the allocatable resources Kubernetes knows (without the pod count and
	// the resources an adapter takes over), plus the adapters' keys.
	Capacity definition.Resources
	// KeyKinds maps each adapter key to the Kind of the adapter that returned it.
	KeyKinds map[string]string
	// Record is Capacity in the record's form: quantities as strings. It does include the
	// pod count, as the record always has.
	Record map[string]string
	// MaxPods is the node's allocatable pod count.
	MaxPods int64
}

// Node reads n's capacity. It fails if an adapter's key is also the name of an allocatable
// resource or a key of another adapter.
func (r *Resolver) Node(n *corev1.Node) (Node, error) {
	body := map[string]int64{}
	record := make(map[string]string, len(n.Status.Allocatable))
	for name, qty := range n.Status.Allocatable {
		if name == corev1.ResourcePods {
			record[string(name)] = qty.String()
			continue
		}
		if _, owned := r.owned[string(name)]; owned {
			continue
		}
		body[string(name)] = quantityOf(name, qty.MilliValue(), qty.Value())
		record[string(name)] = qty.String()
	}
	podsCap := n.Status.Allocatable[corev1.ResourcePods]

	keyKinds := map[string]string{}
	capacity := definition.NewResources(body)
	for _, a := range r.adapters {
		keys, err := a.NodeKeys(n)
		if err != nil {
			return Node{}, fmt.Errorf("resource.Resolver.Node: the %q adapter: %w", a.Kind(), err)
		}
		for _, name := range keys.Names() {
			if _, taken := n.Status.Allocatable[corev1.ResourceName(name)]; taken {
				return Node{}, fmt.Errorf("resource.Resolver.Node: the %q adapter's key %q on node %q is also the name of a resource Kubernetes knows", a.Kind(), name, n.Name)
			}
			if other, taken := keyKinds[name]; taken {
				return Node{}, fmt.Errorf("resource.Resolver.Node: the key %q on node %q is returned by both the %q and the %q adapter", name, n.Name, other, a.Kind())
			}
			keyKinds[name] = a.Kind()
			record[name] = fmt.Sprintf("%d", keys.Get(name))
		}
		capacity = capacity.Add(keys)
	}
	return Node{Capacity: capacity, KeyKinds: keyKinds, Record: record, MaxPods: podsCap.Value()}, nil
}

// quantityOf is the unit the cluster state counts a resource in: millicores for cpu,
// the integer value for every other resource (kube-scheduler's own units).
func quantityOf(name corev1.ResourceName, milli, value int64) int64 {
	if name == corev1.ResourceCPU {
		return milli
	}
	return value
}

// PodRequest returns what p requests of the resources Kubernetes knows, as
// kube-scheduler counts it (resourcehelper.PodRequests), without the resources an adapter
// takes over.
func (r *Resolver) PodRequest(p *corev1.Pod) definition.Resources {
	body := map[string]int64{}
	for name, qty := range resourcehelper.PodRequests(p, PodResourcesOptions) {
		if _, owned := r.owned[string(name)]; owned {
			continue
		}
		body[string(name)] = quantityOf(name, qty.MilliValue(), qty.Value())
	}
	return definition.NewResources(body)
}

// PodDetails returns the request details the adapters read from p, keyed by the adapter's
// Kind. An adapter that reads nothing has no entry.
func (r *Resolver) PodDetails(p *corev1.Pod) (map[string]definition.RequestDetail, error) {
	details := map[string]definition.RequestDetail{}
	for _, a := range r.adapters {
		d, err := a.RequestDetail(p)
		if err != nil {
			return nil, fmt.Errorf("resource.Resolver.PodDetails: the %q adapter: %w", a.Kind(), err)
		}
		if !d.IsZero() {
			details[a.Kind()] = d
		}
	}
	return details, nil
}

// RecordRequestDetail returns the request details of p as the record writes them, keyed
// by the adapter's Kind, or nil if there are none or the run's adapters are the stand-in.
func (r *Resolver) RecordRequestDetail(p *corev1.Pod) (map[string]json.RawMessage, error) {
	if !r.recordDetail {
		return nil, nil
	}
	details, err := r.PodDetails(p)
	if err != nil {
		return nil, err
	}
	if len(details) == 0 {
		return nil, nil
	}
	out := make(map[string]json.RawMessage, len(details))
	for kind, d := range details {
		out[kind] = d.JSON()
	}
	return out, nil
}

// Allocation returns the allocation of the adapters' keys that the bound Pod p holds.
func (r *Resolver) Allocation(p *corev1.Pod) (definition.Resources, error) {
	total := definition.Resources{}
	for _, a := range r.adapters {
		alloc, err := a.Allocation(p)
		if err != nil {
			return definition.Resources{}, fmt.Errorf("resource.Resolver.Allocation: the %q adapter: %w", a.Kind(), err)
		}
		total = total.Add(alloc)
	}
	return total, nil
}

// RecordAllocation returns what the bound Pod p holds, in the record's form: the request
// Kubernetes counts (without what an adapter takes over) and the adapters' allocation.
func (r *Resolver) RecordAllocation(p *corev1.Pod) (map[string]string, error) {
	alloc, err := r.Allocation(p)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for name, qty := range resourcehelper.PodRequests(p, PodResourcesOptions) {
		if _, owned := r.owned[string(name)]; owned {
			continue
		}
		out[string(name)] = qty.String()
	}
	for _, name := range alloc.Names() {
		out[name] = fmt.Sprintf("%d", alloc.Get(name))
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// Satisfies asks each adapter whether the part of allocation that holds its keys (told by
// keyKinds) satisfies what it reads from p.
func (r *Resolver) Satisfies(p *corev1.Pod, allocation definition.Resources, keyKinds map[string]string) error {
	byKind := map[string]map[string]int64{}
	for _, name := range allocation.Names() {
		kind, ok := keyKinds[name]
		if !ok {
			return fmt.Errorf("resource.Resolver.Satisfies: the allocation names %q, which the node does not have", name)
		}
		if byKind[kind] == nil {
			byKind[kind] = map[string]int64{}
		}
		byKind[kind][name] = allocation.Get(name)
	}
	for _, a := range r.adapters {
		detail, err := a.RequestDetail(p)
		if err != nil {
			return fmt.Errorf("resource.Resolver.Satisfies: the %q adapter: %w", a.Kind(), err)
		}
		if err := a.Satisfies(detail, definition.NewResources(byKind[a.Kind()])); err != nil {
			return fmt.Errorf("resource.Resolver.Satisfies: the allocation does not satisfy the %q request: %w", a.Kind(), err)
		}
	}
	return nil
}

// WriteAllocation has each adapter write the part of allocation that holds its keys
// (told by keyKinds) to b.
func (r *Resolver) WriteAllocation(b *corev1.Binding, allocation definition.Resources, keyKinds map[string]string) error {
	byKind := map[string]map[string]int64{}
	for _, name := range allocation.Names() {
		kind, ok := keyKinds[name]
		if !ok {
			return fmt.Errorf("resource.Resolver.WriteAllocation: the allocation names %q, which the node does not have", name)
		}
		if byKind[kind] == nil {
			byKind[kind] = map[string]int64{}
		}
		byKind[kind][name] = allocation.Get(name)
	}
	for _, a := range r.adapters {
		if byKind[a.Kind()] == nil {
			continue
		}
		if err := a.WriteAllocation(b, definition.NewResources(byKind[a.Kind()])); err != nil {
			return fmt.Errorf("resource.Resolver.WriteAllocation: the %q adapter: %w", a.Kind(), err)
		}
	}
	return nil
}
