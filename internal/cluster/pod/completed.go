package pod

import (
	"fmt"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

// completedPodOf returns the ClusterState.CompletedPod value for a Pod the Recorder has
// just recorded as complete (as opposed to deleted: a deletion the scenario causes is not
// a completion), given the virtual times it was bound and completed at.
func (r *Recorder) completedPodOf(p *corev1.Pod, startedAt, finishedAt time.Time) (definition.CompletedPod, error) {
	details, err := r.resolver.PodDetails(p)
	if err != nil {
		return definition.CompletedPod{}, fmt.Errorf("pod.completedPodOf: %w", err)
	}
	return definition.CompletedPod{
		Request:    r.resolver.PodRequest(p),
		Details:    details,
		StartedAt:  startedAt,
		FinishedAt: finishedAt,
	}, nil
}
