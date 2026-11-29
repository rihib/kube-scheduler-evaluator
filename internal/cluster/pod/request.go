package pod

import (
	"fmt"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/internal/util"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	resourcehelper "k8s.io/component-helpers/resource"
)

// RequestOf returns a Pod's resource request in the scheduler port's shape
// (units/U04.md ClusterState), validating that the Pod asks only for what this port
// understands: CPU, memory and the GPU annotations (decisions.md). A Pod with a
// nodeSelector, an affinity, a toleration or any other resource must fail here instead
// of reaching a Scheduler with the constraint silently dropped, which would place it
// somewhere kube-scheduler never would have and change what the record means
// (units/U04.md "黙って無視すると、記録の意味が変わるため").
func RequestOf(p *corev1.Pod) (definition.Request, error) {
	if len(p.Spec.NodeSelector) > 0 {
		return definition.Request{}, fmt.Errorf("pod.RequestOf: pod %s has a nodeSelector, which this scheduler port does not support", util.ResourceKeyOf(p))
	}
	if p.Spec.Affinity != nil {
		return definition.Request{}, fmt.Errorf("pod.RequestOf: pod %s has an affinity, which this scheduler port does not support", util.ResourceKeyOf(p))
	}
	if len(p.Spec.Tolerations) > 0 {
		return definition.Request{}, fmt.Errorf("pod.RequestOf: pod %s has tolerations, which this scheduler port does not support", util.ResourceKeyOf(p))
	}

	var milliCPU, memoryBytes int64
	for name, qty := range resourcehelper.PodRequests(p, podResourceOptions) {
		switch name {
		case corev1.ResourceCPU:
			milliCPU = qty.MilliValue()
		case corev1.ResourceMemory:
			memoryBytes = qty.Value()
		default:
			return definition.Request{}, fmt.Errorf("pod.RequestOf: pod %s requests %s, which this scheduler port does not support", util.ResourceKeyOf(p), name)
		}
	}

	milli, count, err := RequestedGPUOf(p.GetAnnotations())
	if err != nil {
		return definition.Request{}, fmt.Errorf("pod.RequestOf: %w", err)
	}
	return definition.Request{
		MilliCPU:    milliCPU,
		MemoryBytes: memoryBytes,
		GPUMilli:    milli,
		GPUCount:    count,
	}, nil
}

// completedPodOf returns the ClusterState.CompletedPod value for a Pod the Recorder has
// just recorded as complete (as opposed to deleted, units/U04.md ClusterState.Completed
// "シナリオの定める削除は含まない"), given the virtual times it was bound and completed at.
func completedPodOf(p *corev1.Pod, startedAt, finishedAt time.Time) (definition.CompletedPod, error) {
	req, err := RequestOf(p)
	if err != nil {
		return definition.CompletedPod{}, fmt.Errorf("pod.completedPodOf: %w", err)
	}
	return definition.CompletedPod{Request: req, StartedAt: startedAt, FinishedAt: finishedAt}, nil
}
