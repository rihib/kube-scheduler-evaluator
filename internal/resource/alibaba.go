package resource

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

// This file is an adapter for the one format evaluator understood before callers
// passed adapters of their own: a device count on the Node, a share and a count on the
// Pod, and the devices chosen for the bound Pod, all as annotations. A Scenario that
// passes no adapter gets it. It goes away once every caller passes its own adapter.

// The annotation keys of the format. A Pod carries its own request (MilliAnnotationKey,
// CountAnnotationKey); whoever places it writes the devices it chose to IndexAnnotationKey,
// their numbers joined by "-". A Node carries the number of devices it has under
// CountAnnotationKey too.
const (
	MilliAnnotationKey = "alibabacloud.com/gpu-milli"
	CountAnnotationKey = "alibabacloud.com/gpu-count"
	IndexAnnotationKey = "alibabacloud.com/gpu-index"

	// gpuCapacityMilli is the capacity of one device, in the same unit as
	// MilliAnnotationKey.
	gpuCapacityMilli = 1000
)

// gpuResourceKey returns the key of the device at index i, in the record's
// resource_capacity and allocated_resource.
func gpuResourceKey(index int) string {
	return fmt.Sprintf("gpu-%d", index)
}

// parseNonNegativeCount parses an annotation's value as a non-negative integer (a
// count of devices, or a device's milli share), returning an error named after the
// annotation key if it is not one. These annotations never carry a "-" of their own
// (IndexAnnotationKey reserves "-" as the separator between device numbers), so any
// value this rejects is a genuinely malformed annotation, not a valid negative quantity
// that happens to look wrong.
func parseNonNegativeCount(key, raw string) (int, error) {
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid %s annotation %q", key, raw)
	}
	return n, nil
}

// NodeGPUCapacityOf returns the per-device capacity entries for a Node whose
// CountAnnotationKey annotation names its number of devices, each holding
// gpuCapacityMilli. It returns nil, nil if the Node carries no CountAnnotationKey
// annotation (not a device node).
func NodeGPUCapacityOf(annotations map[string]string) (map[string]string, error) {
	raw, ok := annotations[CountAnnotationKey]
	if !ok {
		return nil, nil
	}
	count, err := parseNonNegativeCount(CountAnnotationKey, raw)
	if err != nil {
		return nil, fmt.Errorf("resource.NodeGPUCapacityOf: %w", err)
	}
	capacity := make(map[string]string, count)
	for i := 0; i < count; i++ {
		capacity[gpuResourceKey(i)] = strconv.Itoa(gpuCapacityMilli)
	}
	return capacity, nil
}

// RequestedGPUOf returns a pending Pod's request, read from its own MilliAnnotationKey
// and CountAnnotationKey annotations, the same two keys a placed Pod keeps alongside the
// IndexAnnotationKey the scheduler adds. It returns milli 0 and count 0 for a Pod that
// requests no device at all (no MilliAnnotationKey). count defaults to 1 (one Pod
// sharing less than one device) when CountAnnotationKey is absent.
func RequestedGPUOf(annotations map[string]string) (milli int64, count int, err error) {
	milliRaw, hasMilli := annotations[MilliAnnotationKey]
	if !hasMilli {
		if _, hasCount := annotations[CountAnnotationKey]; hasCount {
			return 0, 0, fmt.Errorf("resource.RequestedGPUOf: %s is set but %s is missing", CountAnnotationKey, MilliAnnotationKey)
		}
		return 0, 0, nil
	}
	m, err := parseNonNegativeCount(MilliAnnotationKey, milliRaw)
	if err != nil {
		return 0, 0, err
	}
	if m < 1 || m > gpuCapacityMilli {
		return 0, 0, fmt.Errorf("resource.RequestedGPUOf: %s %q must be between 1 and %d", MilliAnnotationKey, milliRaw, gpuCapacityMilli)
	}
	requestedCount := 1
	if countRaw, ok := annotations[CountAnnotationKey]; ok {
		c, err := parseNonNegativeCount(CountAnnotationKey, countRaw)
		if err != nil {
			return 0, 0, err
		}
		if c < 1 {
			return 0, 0, fmt.Errorf("resource.RequestedGPUOf: %s %q must be at least 1", CountAnnotationKey, countRaw)
		}
		requestedCount = c
	}
	return int64(m), requestedCount, nil
}

// gpuAllocatedResourceOf returns the per-device allocation for a bound Pod whose
// IndexAnnotationKey annotation names the devices it was placed on, each holding the
// share named by its MilliAnnotationKey annotation. It returns nil, nil if the Pod
// carries none of MilliAnnotationKey, CountAnnotationKey or IndexAnnotationKey (not a
// device Pod at all).
//
// A Pod that asked for a device (MilliAnnotationKey or CountAnnotationKey set) must
// already carry IndexAnnotationKey by the time this is called, at bind time. A device
// Pod reaching bind with no index is a bug upstream, not a Pod that uses no device:
// recording it as that would let it silently vanish from the aggregation's device usage.
func gpuAllocatedResourceOf(annotations map[string]string) (map[string]string, error) {
	indexRaw, hasIndex := annotations[IndexAnnotationKey]
	_, hasMilli := annotations[MilliAnnotationKey]
	countRaw, hasCount := annotations[CountAnnotationKey]

	if !hasIndex || indexRaw == "" {
		if hasMilli || hasCount {
			return nil, fmt.Errorf(
				"resource.gpuAllocatedResourceOf: %s or %s is set but %s is missing",
				MilliAnnotationKey, CountAnnotationKey, IndexAnnotationKey,
			)
		}
		return nil, nil
	}
	milliRaw, ok := annotations[MilliAnnotationKey]
	if !ok {
		return nil, fmt.Errorf("resource.gpuAllocatedResourceOf: %s is set but %s is missing", IndexAnnotationKey, MilliAnnotationKey)
	}
	milli, err := parseNonNegativeCount(MilliAnnotationKey, milliRaw)
	if err != nil {
		return nil, fmt.Errorf("resource.gpuAllocatedResourceOf: %w", err)
	}
	// Record the parsed number, not the annotation's own spelling: the capacity side
	// writes gpuCapacityMilli through strconv.Itoa (NodeGPUCapacityOf), so a Pod
	// annotated "+500" or "0500" would otherwise leave the record comparing shares in
	// two different spellings of the same quantity.
	milliValue := strconv.Itoa(milli)

	parts := strings.Split(indexRaw, "-")
	if hasCount {
		count, err := parseNonNegativeCount(CountAnnotationKey, countRaw)
		if err != nil {
			return nil, fmt.Errorf("resource.gpuAllocatedResourceOf: %w", err)
		}
		if len(parts) != count {
			return nil, fmt.Errorf(
				"resource.gpuAllocatedResourceOf: %s %q names %d devices but %s is %q",
				IndexAnnotationKey, indexRaw, len(parts), CountAnnotationKey, countRaw,
			)
		}
	}

	allocated := make(map[string]string, len(parts))
	for _, part := range parts {
		// strings.Split on "-" never hands back a part that itself starts with "-"
		// (IndexAnnotationKey's own separator), so Atoi failing here always means a
		// non-numeric part, never a valid negative device number to additionally reject.
		index, err := strconv.Atoi(part)
		if err != nil {
			return nil, fmt.Errorf("resource.gpuAllocatedResourceOf: invalid device index %q in %s %q", part, IndexAnnotationKey, indexRaw)
		}
		key := gpuResourceKey(index)
		if _, dup := allocated[key]; dup {
			return nil, fmt.Errorf("resource.gpuAllocatedResourceOf: %s %q names device %d more than once", IndexAnnotationKey, indexRaw, index)
		}
		allocated[key] = milliValue
	}
	return allocated, nil
}

// annotationAdapter is the definition.Adapter of the annotation format above. Its request
// detail is a list with one share per requested device, such as ["500","500"].
type annotationAdapter struct{}

// NewAnnotationAdapter returns the adapter of the annotation format this file defines.
func NewAnnotationAdapter() definition.Adapter { return annotationAdapter{} }

func (annotationAdapter) Kind() string { return "gpu" }

func (annotationAdapter) OwnedResources() []string { return nil }

func (annotationAdapter) NodeKeys(n *corev1.Node) (definition.Resources, error) {
	capacity, err := NodeGPUCapacityOf(n.GetAnnotations())
	if err != nil {
		return definition.Resources{}, err
	}
	return stringsToResources(capacity)
}

func (annotationAdapter) RequestDetail(p *corev1.Pod) (definition.RequestDetail, error) {
	milli, count, err := RequestedGPUOf(p.GetAnnotations())
	if err != nil {
		return definition.RequestDetail{}, err
	}
	if count == 0 {
		return definition.RequestDetail{}, nil
	}
	shares := make([]string, count)
	for i := range shares {
		shares[i] = strconv.FormatInt(milli, 10)
	}
	return definition.NewRequestDetail(shares)
}

func (annotationAdapter) Allocation(p *corev1.Pod) (definition.Resources, error) {
	allocated, err := gpuAllocatedResourceOf(p.GetAnnotations())
	if err != nil {
		return definition.Resources{}, err
	}
	return stringsToResources(allocated)
}

// Satisfies accepts an allocation that holds, on each of as many devices as the request
// has shares, the share the request names.
func (annotationAdapter) Satisfies(detail definition.RequestDetail, allocation definition.Resources) error {
	var shares []string
	if !detail.IsZero() {
		if err := detail.Decode(&shares); err != nil {
			return err
		}
	}
	want := slicesSorted(shares)
	var got []string
	for _, name := range allocation.Names() {
		got = append(got, strconv.FormatInt(allocation.Get(name), 10))
	}
	got = slicesSorted(got)
	if strings.Join(want, ",") != strings.Join(got, ",") {
		return fmt.Errorf("allocated shares %v do not match the requested shares %v", got, want)
	}
	return nil
}

// WriteAllocation writes the device numbers of allocation to IndexAnnotationKey.
func (annotationAdapter) WriteAllocation(b *corev1.Binding, allocation definition.Resources) error {
	names := allocation.Names()
	if len(names) == 0 {
		return nil
	}
	indexes := make([]int, len(names))
	for i, name := range names {
		index, err := strconv.Atoi(strings.TrimPrefix(name, "gpu-"))
		if err != nil || gpuResourceKey(index) != name {
			return fmt.Errorf("resource.annotationAdapter.WriteAllocation: %q is not the key of a device", name)
		}
		indexes[i] = index
	}
	sort.Ints(indexes)
	parts := make([]string, len(indexes))
	for i, index := range indexes {
		parts[i] = strconv.Itoa(index)
	}
	if b.Annotations == nil {
		b.Annotations = make(map[string]string, 1)
	}
	b.Annotations[IndexAnnotationKey] = strings.Join(parts, "-")
	return nil
}

func slicesSorted(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

// stringsToResources reads a map of integer strings (the record's form) as Resources.
func stringsToResources(m map[string]string) (definition.Resources, error) {
	quantities := make(map[string]int64, len(m))
	for name, raw := range m {
		qty, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return definition.Resources{}, fmt.Errorf("resource: %q is not an integer quantity of %q", raw, name)
		}
		quantities[name] = qty
	}
	return definition.NewResources(quantities), nil
}
