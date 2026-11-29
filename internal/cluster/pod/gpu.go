package pod

import (
	"fmt"
	"strconv"
	"strings"
)

// GPU annotation keys (decisions.md "GPU の annotation の形"): the same annotation
// format FGD's public implementation uses for 1-GPU-milli sharing. A Pod carries its
// own request (MilliAnnotationKey, CountAnnotationKey); the scheduler that places it
// writes the GPUs it chose to IndexAnnotationKey, their numbers joined by "-"
// (decisions.md). A Node carries the number of GPUs it has under CountAnnotationKey
// too (units/U03.md "Node 側の GPU の枚数も alibabacloud.com/gpu-count annotation で
// 持つ": decisions.md names no separate key for the Node side, so this unit reuses the
// Pod side's key for the Node's own "how many it has", distinct from the Pod's "how
// many it wants").
const (
	MilliAnnotationKey = "alibabacloud.com/gpu-milli"
	CountAnnotationKey = "alibabacloud.com/gpu-count"
	IndexAnnotationKey = "alibabacloud.com/gpu-index"

	// gpuCapacityMilli is the capacity of one GPU, in the same unit as
	// MilliAnnotationKey (decisions.md: "1 枚の容量は 1000 milli とする").
	gpuCapacityMilli = 1000
)

// gpuResourceKey returns the resource_capacity / allocated_resource map key
// (research.md section 10.5) for the GPU at index i (units/U03.md: capacity and
// allocation are recorded per GPU, not as one combined quantity).
func gpuResourceKey(index int) string {
	return fmt.Sprintf("gpu-%d", index)
}

// parseNonNegativeCount parses an annotation's value as a non-negative integer (a
// count of GPUs, or a GPU's milli share), returning an error named after the
// annotation key if it is not one. GPU annotations never carry a "-" of their own
// (IndexAnnotationKey reserves "-" as the separator between GPU numbers, decisions.md),
// so any value this rejects is a genuinely malformed annotation, not a valid negative
// quantity that happens to look wrong.
func parseNonNegativeCount(key, raw string) (int, error) {
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid %s annotation %q", key, raw)
	}
	return n, nil
}

// NodeGPUCapacityOf returns the per-GPU resource_capacity entries (units/U03.md) for
// a Node whose CountAnnotationKey annotation names its number of GPUs, each holding
// gpuCapacityMilli. It returns nil, nil if the Node carries no CountAnnotationKey
// annotation (not a GPU node).
//
// It reads a Node's annotations even though it otherwise lives beside the Pod-side
// helpers in this file: it is exported from package pod, not from package cluster where
// its only caller (capacityOf) lives, so that it can share CountAnnotationKey,
// gpuResourceKey and gpuCapacityMilli with gpuAllocatedResourceOf below without
// exporting those details to cluster too, and without cluster and pod importing each
// other's GPU constants back and forth.
func NodeGPUCapacityOf(annotations map[string]string) (map[string]string, error) {
	raw, ok := annotations[CountAnnotationKey]
	if !ok {
		return nil, nil
	}
	count, err := parseNonNegativeCount(CountAnnotationKey, raw)
	if err != nil {
		return nil, fmt.Errorf("pod.NodeGPUCapacityOf: %w", err)
	}
	capacity := make(map[string]string, count)
	for i := 0; i < count; i++ {
		capacity[gpuResourceKey(i)] = strconv.Itoa(gpuCapacityMilli)
	}
	return capacity, nil
}

// NodeGPUFreeOf returns a Node's free GPU milli, keyed by GPU index (units/U04.md
// ClusterState.Node.GPUs), and its total GPU capacity (units/U04.md
// ClusterState.Node.Capacity.GPUMilli): the number of GPUs named by the Node's
// CountAnnotationKey annotation, times gpuCapacityMilli. free starts at gpuCapacityMilli
// for every GPU and is reduced by the allocation of each Pod in boundPodAnnotations (the
// annotations of the Pods bound to this Node). It returns nil, 0, nil for a Node with no
// CountAnnotationKey annotation (not a GPU node).
//
// Exported from package pod for the same reason as NodeGPUCapacityOf: so that a caller
// in package cluster (units/U04.md's ClusterState builder) never has to parse the
// "gpu-N" key format itself, keeping that detail in this one file alongside
// PodGPUAllocationOf, which it calls.
func NodeGPUFreeOf(nodeAnnotations map[string]string, boundPodAnnotations []map[string]string) (free map[int]int64, capacityMilli int64, err error) {
	raw, ok := nodeAnnotations[CountAnnotationKey]
	if !ok {
		return nil, 0, nil
	}
	count, err := parseNonNegativeCount(CountAnnotationKey, raw)
	if err != nil {
		return nil, 0, fmt.Errorf("pod.NodeGPUFreeOf: %w", err)
	}
	free = make(map[int]int64, count)
	for i := 0; i < count; i++ {
		free[i] = gpuCapacityMilli
	}
	for _, annotations := range boundPodAnnotations {
		allocated, err := PodGPUAllocationOf(annotations)
		if err != nil {
			return nil, 0, fmt.Errorf("pod.NodeGPUFreeOf: %w", err)
		}
		for idx, milli := range allocated {
			free[idx] -= milli
		}
	}
	return free, int64(count) * gpuCapacityMilli, nil
}

// RequestedGPUOf returns a pending Pod's GPU request (units/U04.md ClusterState),
// read from its own MilliAnnotationKey and CountAnnotationKey annotations
// (decisions.md) — the same two keys a placed Pod keeps, alongside the IndexAnnotationKey
// the scheduler adds. It returns milli 0 and count 0 for a Pod that does not request a
// GPU at all (no MilliAnnotationKey). count defaults to 1 (one Pod sharing less than one
// GPU) when CountAnnotationKey is absent.
func RequestedGPUOf(annotations map[string]string) (milli int64, count int, err error) {
	milliRaw, hasMilli := annotations[MilliAnnotationKey]
	if !hasMilli {
		if _, hasCount := annotations[CountAnnotationKey]; hasCount {
			return 0, 0, fmt.Errorf("pod.RequestedGPUOf: %s is set but %s is missing", CountAnnotationKey, MilliAnnotationKey)
		}
		return 0, 0, nil
	}
	m, err := parseNonNegativeCount(MilliAnnotationKey, milliRaw)
	if err != nil {
		return 0, 0, err
	}
	if m < 1 || m > gpuCapacityMilli {
		return 0, 0, fmt.Errorf("pod.RequestedGPUOf: %s %q must be between 1 and %d", MilliAnnotationKey, milliRaw, gpuCapacityMilli)
	}
	requestedCount := 1
	if countRaw, ok := annotations[CountAnnotationKey]; ok {
		c, err := parseNonNegativeCount(CountAnnotationKey, countRaw)
		if err != nil {
			return 0, 0, err
		}
		if c < 1 {
			return 0, 0, fmt.Errorf("pod.RequestedGPUOf: %s %q must be at least 1", CountAnnotationKey, countRaw)
		}
		requestedCount = c
	}
	return int64(m), requestedCount, nil
}

// PodGPUAllocationOf returns a bound Pod's GPU allocation, keyed by GPU index (an int,
// unlike gpuAllocatedResourceOf's "gpu-N" string keys for the record), for callers that
// need to subtract the allocation from a Node's free GPU milli (units/U04.md
// ClusterState). It returns nil, nil for a Pod that is not a GPU Pod.
func PodGPUAllocationOf(annotations map[string]string) (map[int]int64, error) {
	allocated, err := gpuAllocatedResourceOf(annotations)
	if err != nil {
		return nil, fmt.Errorf("pod.PodGPUAllocationOf: %w", err)
	}
	if len(allocated) == 0 {
		return nil, nil
	}
	out := make(map[int]int64, len(allocated))
	for key, value := range allocated {
		idxStr := strings.TrimPrefix(key, "gpu-")
		idx, err := strconv.Atoi(idxStr)
		if err != nil {
			return nil, fmt.Errorf("pod.PodGPUAllocationOf: invalid allocated_resource key %q", key)
		}
		milli, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("pod.PodGPUAllocationOf: invalid allocated_resource value %q for %q", value, key)
		}
		out[idx] = milli
	}
	return out, nil
}

// gpuAllocatedResourceOf returns the per-GPU allocated_resource entries
// (units/U03.md) for a bound Pod whose IndexAnnotationKey annotation names the GPUs
// it was placed on (the scheduler's allocation result), each holding the share named
// by its MilliAnnotationKey annotation. It returns nil, nil if the Pod carries none of
// MilliAnnotationKey, CountAnnotationKey or IndexAnnotationKey (not a GPU Pod at all).
//
// A Pod that asked for a GPU (MilliAnnotationKey or CountAnnotationKey set) must
// already carry IndexAnnotationKey by the time this is called (at bind time): the
// kube-scheduler plugin path and the new entry point both set it before the Pod is
// recorded as bound (units/U03.md), so this function does not need to know which one
// did, but a GPU Pod reaching bind with no index yet is a bug upstream rather than a
// Pod this experiment modeled as "using no GPU" — recording it as such
// would let a GPU-bound Pod silently vanish from the aggregation's GPU usage.
func gpuAllocatedResourceOf(annotations map[string]string) (map[string]string, error) {
	indexRaw, hasIndex := annotations[IndexAnnotationKey]
	_, hasMilli := annotations[MilliAnnotationKey]
	countRaw, hasCount := annotations[CountAnnotationKey]

	if !hasIndex || indexRaw == "" {
		if hasMilli || hasCount {
			return nil, fmt.Errorf(
				"pod.gpuAllocatedResourceOf: %s or %s is set but %s is missing",
				MilliAnnotationKey, CountAnnotationKey, IndexAnnotationKey,
			)
		}
		return nil, nil
	}
	milliRaw, ok := annotations[MilliAnnotationKey]
	if !ok {
		return nil, fmt.Errorf("pod.gpuAllocatedResourceOf: %s is set but %s is missing", IndexAnnotationKey, MilliAnnotationKey)
	}
	milli, err := parseNonNegativeCount(MilliAnnotationKey, milliRaw)
	if err != nil {
		return nil, fmt.Errorf("pod.gpuAllocatedResourceOf: %w", err)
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
			return nil, fmt.Errorf("pod.gpuAllocatedResourceOf: %w", err)
		}
		if len(parts) != count {
			return nil, fmt.Errorf(
				"pod.gpuAllocatedResourceOf: %s %q names %d GPUs but %s is %q",
				IndexAnnotationKey, indexRaw, len(parts), CountAnnotationKey, countRaw,
			)
		}
	}

	allocated := make(map[string]string, len(parts))
	for _, part := range parts {
		// strings.Split on "-" never hands back a part that itself starts with "-"
		// (IndexAnnotationKey's own separator), so Atoi failing here always means a
		// non-numeric part, never a valid negative GPU number to additionally reject.
		index, err := strconv.Atoi(part)
		if err != nil {
			return nil, fmt.Errorf("pod.gpuAllocatedResourceOf: invalid GPU index %q in %s %q", part, IndexAnnotationKey, indexRaw)
		}
		key := gpuResourceKey(index)
		if _, dup := allocated[key]; dup {
			return nil, fmt.Errorf("pod.gpuAllocatedResourceOf: %s %q names GPU %d more than once", IndexAnnotationKey, indexRaw, index)
		}
		allocated[key] = milliValue
	}
	return allocated, nil
}
