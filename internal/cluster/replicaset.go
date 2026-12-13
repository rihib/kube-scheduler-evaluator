package cluster

import (
	"context"
	"log/slog"

	"github.com/pfnet/kube-scheduler-evaluator/internal/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// deleteReplicaSetWithPods deletes the ReplicaSet that obj names, and then the Pods it
// controls. The fake API server has no garbage collector, so the Pods have to be deleted
// by hand; the ReplicaSet goes first so that syncReplicaSet does not create them again.
// A ReplicaSet that is already gone is not an error: the delete event may be sent again.
func (m *manager) deleteReplicaSetWithPods(ctx context.Context, obj *unstructured.Unstructured) error {
	rs, err := m.client.AppsV1().ReplicaSets(obj.GetNamespace()).Get(ctx, obj.GetName(), metav1.GetOptions{})
	if errors.IsNotFound(err) {
		slog.WarnContext(ctx, "replicaset not found, might be already deleted", "object", util.ResourceKeyOf(obj))
		return nil
	}
	if err != nil {
		return err
	}
	if err := m.client.AppsV1().ReplicaSets(rs.Namespace).Delete(ctx, rs.Name, metav1.DeleteOptions{}); err != nil && !errors.IsNotFound(err) {
		return err
	}
	pods, err := m.client.CoreV1().Pods(rs.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	for _, pod := range pods.Items {
		controller := metav1.GetControllerOf(&pod)
		if controller == nil || controller.UID != rs.UID {
			continue
		}
		if err := m.client.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil && !errors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (m *manager) syncReplicaSet(ctx context.Context) error {
	replicasets, err := m.client.AppsV1().ReplicaSets("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	pods, err := m.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	podsByOwner := make(map[types.UID][]*corev1.Pod)
	for i := range pods.Items {
		pod := &pods.Items[i]
		for _, owner := range pod.OwnerReferences {
			podsByOwner[owner.UID] = append(podsByOwner[owner.UID], pod)
		}
	}
	for _, rs := range replicasets.Items {
		ownedPods := podsByOwner[rs.UID]
		diff := int(*rs.Spec.Replicas) - len(ownedPods)
		if diff > 0 {
			for range diff {
				tmpl := rs.Spec.Template.DeepCopy()
				newPod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						GenerateName: rs.Name + "-",
						Namespace:    rs.Namespace,
						Labels:       tmpl.Labels,
						Annotations:  tmpl.Annotations,
					},
					Spec: tmpl.Spec,
				}
				newPod.OwnerReferences = []metav1.OwnerReference{
					*metav1.NewControllerRef(&rs, rs.GroupVersionKind()),
				}
				created, err := m.client.CoreV1().Pods(rs.Namespace).Create(ctx, newPod, metav1.CreateOptions{})
				if err != nil {
					return err
				}
				slog.DebugContext(ctx, "create missing replicaset child pod", "pod", created.Name)
			}
		}
		if diff < 0 {
			for i := 0; i < -diff && i < len(ownedPods); i++ {
				err := m.client.CoreV1().Pods(ownedPods[i].Namespace).Delete(ctx, ownedPods[i].Name, metav1.DeleteOptions{})
				if err != nil {
					return err
				}
				slog.DebugContext(ctx, "delete excess replicaset child pod", "pod", ownedPods[i].Name)
			}
		}
	}
	return nil
}
