package definition

import (
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

// RequestDetail is what an adapter reads from a Pod beyond the resources Kubernetes
// itself knows: the fine-grained shape of the request. It is a comparable value (it
// holds canonical JSON), so a Scheduler can group Pods that ask for the same shape with
// ==, and it is written to the transition record as it is. The zero value means the Pod
// asks for nothing of the adapter.
type RequestDetail struct {
	encoded string
}

// NewRequestDetail returns the RequestDetail of v, which must marshal to JSON. A nil v
// gives the zero value.
func NewRequestDetail(v any) (RequestDetail, error) {
	if v == nil {
		return RequestDetail{}, nil
	}
	// json.Marshal writes map keys in sorted order, so equal values give equal text.
	b, err := json.Marshal(v)
	if err != nil {
		return RequestDetail{}, fmt.Errorf("definition.NewRequestDetail: %w", err)
	}
	return RequestDetail{encoded: string(b)}, nil
}

// IsZero reports whether d is the zero value.
func (d RequestDetail) IsZero() bool { return d.encoded == "" }

// JSON returns d as JSON, or nil for the zero value.
func (d RequestDetail) JSON() json.RawMessage {
	if d.encoded == "" {
		return nil
	}
	return json.RawMessage(d.encoded)
}

// Decode unmarshals d into v. It fails for the zero value.
func (d RequestDetail) Decode(v any) error {
	if d.encoded == "" {
		return fmt.Errorf("definition.RequestDetail.Decode: the detail is the zero value")
	}
	if err := json.Unmarshal([]byte(d.encoded), v); err != nil {
		return fmt.Errorf("definition.RequestDetail.Decode: %w", err)
	}
	return nil
}

// Adapter reads and writes what evaluator does not know about: the adapter's own keys on
// a Node (one per item the adapter counts, say), the fine-grained shape of a Pod's request, and the
// allocation of those keys to a bound Pod. One Adapter is for one kind of thing; a
// Scenario that has two kinds passes two Adapters.
//
// Every method is pure (the same input gives the same answer) and may be called from
// several goroutines at once. WriteAllocation and Allocation round-trip: copying the
// annotations of a Binding that WriteAllocation wrote onto a Pod, which is what the fake
// API server does, then calling Allocation on that Pod returns the same allocation.
// adaptertest.Check verifies these promises.
type Adapter interface {
	// Kind names what the adapter is for. It is the key of the adapter's request detail
	// in the transition record, so it must be unique among a Scenario's adapters.
	Kind() string
	// OwnedResources are the names of the resources Kubernetes itself knows (such as
	// an extended resource) that the adapter takes over. Evaluator drops them from the
	// node capacity and the Pod request it reads from Kubernetes, so that nothing is
	// counted twice. Empty if there are none.
	OwnedResources() []string
	// NodeKeys returns the adapter's keys of n and the capacity of each. It returns the
	// zero Resources for a node that has none. A key must not be the name of a resource
	// Kubernetes knows nor a key of another adapter.
	NodeKeys(n *corev1.Node) (Resources, error)
	// RequestDetail returns the fine-grained shape of what p asks for, or the zero
	// value if p asks for nothing of this adapter.
	RequestDetail(p *corev1.Pod) (RequestDetail, error)
	// Allocation returns the allocation of the adapter's keys that p, a bound Pod,
	// holds (the zero Resources for a Pod that holds none).
	Allocation(p *corev1.Pod) (Resources, error)
	// Satisfies reports whether allocation, which holds only the adapter's keys, meets
	// what detail asks for. Evaluator checks only that the total allocated of each key
	// stays within the node's capacity; whether the allocation answers the request is
	// for the adapter to say.
	Satisfies(detail RequestDetail, allocation Resources) error
	// WriteAllocation writes allocation to b, the Binding of a Pod a custom scheduler
	// placed. The fake API server copies the Binding's annotations onto the Pod.
	WriteAllocation(b *corev1.Binding, allocation Resources) error
}
