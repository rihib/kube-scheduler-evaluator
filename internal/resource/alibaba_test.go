package resource

import (
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition/adaptertest"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// annotationMapCase is one case for a function that turns a Pod's or Node's
// annotations into the record's per-GPU map (NodeGPUCapacityOf,
// gpuAllocatedResourceOf).
type annotationMapCase struct {
	name        string
	annotations map[string]string
	want        map[string]string
	wantErr     bool
}

// runAnnotationMapCases runs each case against fn, naming it fnName in failures.
func runAnnotationMapCases(t *testing.T, fnName string, fn func(map[string]string) (map[string]string, error), tests []annotationMapCase) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := fn(tt.annotations)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("%s(%v) = %v, <nil>, want an error", fnName, tt.annotations, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("%s(%v) returned an unexpected error: %v", fnName, tt.annotations, err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("%s(%v) = %v, want %v", fnName, tt.annotations, got, tt.want)
			}
			for k, v := range tt.want {
				if got[k] != v {
					t.Errorf("%s(%v)[%q] = %q, want %q", fnName, tt.annotations, k, got[k], v)
				}
			}
		})
	}
}

// TestNodeGPUCapacityOf covers NodeGPUCapacityOf's error branches and its boundary
// cases: an explicit gpu-count of "0", and no CountAnnotationKey annotation at all.
func TestNodeGPUCapacityOf(t *testing.T) {
	tests := []annotationMapCase{
		{
			name:        "no CountAnnotationKey annotation at all: not a GPU node",
			annotations: map[string]string{},
			want:        nil,
		},
		{
			name:        "CountAnnotationKey is 0: a GPU node registered with no GPUs",
			annotations: map[string]string{CountAnnotationKey: "0"},
			want:        map[string]string{},
		},
		{
			name:        "CountAnnotationKey is 2: one entry per GPU",
			annotations: map[string]string{CountAnnotationKey: "2"},
			want:        map[string]string{"gpu-0": "1000", "gpu-1": "1000"},
		},
		{
			name:        "CountAnnotationKey is not a number",
			annotations: map[string]string{CountAnnotationKey: "abc"},
			wantErr:     true,
		},
		{
			name:        "CountAnnotationKey is negative",
			annotations: map[string]string{CountAnnotationKey: "-1"},
			wantErr:     true,
		},
	}
	runAnnotationMapCases(t, "NodeGPUCapacityOf", NodeGPUCapacityOf, tests)
}

// TestGPUAllocatedResourceOf covers gpuAllocatedResourceOf's error branches (a GPU
// request with no index, a malformed milli share, a malformed or inconsistent index)
// and its boundary cases (an explicit gpu-index of "" and an explicit gpu-count of "0").
func TestGPUAllocatedResourceOf(t *testing.T) {
	tests := []annotationMapCase{
		{
			name:        "no GPU annotation at all: not a GPU Pod",
			annotations: map[string]string{},
			want:        nil,
		},
		{
			name:        "IndexAnnotationKey is explicitly empty, with no milli or count: not placed on a GPU",
			annotations: map[string]string{IndexAnnotationKey: ""},
			want:        nil,
		},
		{
			name:        "one GPU, less than a whole one",
			annotations: map[string]string{IndexAnnotationKey: "0", MilliAnnotationKey: "500"},
			want:        map[string]string{"gpu-0": "500"},
		},
		{
			name: "two whole GPUs, their count matches the index count",
			annotations: map[string]string{
				IndexAnnotationKey: "0-1", MilliAnnotationKey: "1000", CountAnnotationKey: "2",
			},
			want: map[string]string{"gpu-0": "1000", "gpu-1": "1000"},
		},
		{
			name:        "MilliAnnotationKey is 0: a GPU Pod asking for no share of it",
			annotations: map[string]string{IndexAnnotationKey: "0", MilliAnnotationKey: "0"},
			want:        map[string]string{"gpu-0": "0"},
		},
		{
			name:        "MilliAnnotationKey carries a leading plus: recorded as the plain number",
			annotations: map[string]string{IndexAnnotationKey: "0", MilliAnnotationKey: "+500"},
			want:        map[string]string{"gpu-0": "500"},
		},
		{
			name:        "MilliAnnotationKey is set but IndexAnnotationKey is missing",
			annotations: map[string]string{MilliAnnotationKey: "500"},
			wantErr:     true,
		},
		{
			name:        "CountAnnotationKey is set but IndexAnnotationKey is missing",
			annotations: map[string]string{CountAnnotationKey: "1"},
			wantErr:     true,
		},
		{
			name:        "IndexAnnotationKey is set but MilliAnnotationKey is missing",
			annotations: map[string]string{IndexAnnotationKey: "0"},
			wantErr:     true,
		},
		{
			name:        "MilliAnnotationKey is not a number",
			annotations: map[string]string{IndexAnnotationKey: "0", MilliAnnotationKey: "500m"},
			wantErr:     true,
		},
		{
			name:        "MilliAnnotationKey is negative",
			annotations: map[string]string{IndexAnnotationKey: "0", MilliAnnotationKey: "-500"},
			wantErr:     true,
		},
		{
			name:        "an index part is not a number",
			annotations: map[string]string{IndexAnnotationKey: "0-abc", MilliAnnotationKey: "1000"},
			wantErr:     true,
		},
		{
			name: "the index count does not match CountAnnotationKey",
			annotations: map[string]string{
				IndexAnnotationKey: "0-1", MilliAnnotationKey: "1000", CountAnnotationKey: "1",
			},
			wantErr: true,
		},
		{
			name: "the same GPU number appears twice in IndexAnnotationKey",
			annotations: map[string]string{
				IndexAnnotationKey: "0-0", MilliAnnotationKey: "1000", CountAnnotationKey: "2",
			},
			wantErr: true,
		},
	}
	runAnnotationMapCases(t, "gpuAllocatedResourceOf", gpuAllocatedResourceOf, tests)
}

// TestRequestedGPUOf covers RequestedGPUOf's boundary cases (milli exactly 1000, one
// milli over that boundary) and its error branches (CountAnnotationKey with no
// MilliAnnotationKey, an explicit count of 0).
func TestRequestedGPUOf(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		wantMilli   int64
		wantCount   int
		wantErr     bool
	}{
		{
			name:        "no GPU annotation at all: not a GPU Pod",
			annotations: map[string]string{},
			wantMilli:   0,
			wantCount:   0,
		},
		{
			name:        "milli of exactly 1000 (a whole GPU) succeeds, with the default count of 1",
			annotations: map[string]string{MilliAnnotationKey: "1000"},
			wantMilli:   1000,
			wantCount:   1,
		},
		{
			name:        "milli of 1001, one over a whole GPU, fails",
			annotations: map[string]string{MilliAnnotationKey: "1001"},
			wantErr:     true,
		},
		{
			name:        "milli of 0 fails: a GPU Pod must ask for a positive share",
			annotations: map[string]string{MilliAnnotationKey: "0"},
			wantErr:     true,
		},
		{
			name:        "explicit count of 2 is used instead of the default",
			annotations: map[string]string{MilliAnnotationKey: "500", CountAnnotationKey: "2"},
			wantMilli:   500,
			wantCount:   2,
		},
		{
			name:        "explicit count of 0 fails: a GPU Pod must ask for at least one GPU",
			annotations: map[string]string{MilliAnnotationKey: "500", CountAnnotationKey: "0"},
			wantErr:     true,
		},
		{
			name:        "CountAnnotationKey is set but MilliAnnotationKey is missing",
			annotations: map[string]string{CountAnnotationKey: "1"},
			wantErr:     true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			milli, count, err := RequestedGPUOf(tt.annotations)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("RequestedGPUOf(%v) = %d, %d, <nil>, want an error", tt.annotations, milli, count)
				}
				return
			}
			if err != nil {
				t.Fatalf("RequestedGPUOf(%v) returned an unexpected error: %v", tt.annotations, err)
			}
			if milli != tt.wantMilli || count != tt.wantCount {
				t.Errorf("RequestedGPUOf(%v) = %d, %d, want %d, %d", tt.annotations, milli, count, tt.wantMilli, tt.wantCount)
			}
		})
	}
}

// TestAnnotationAdapter_KeepsTheAdapterPromises runs the check every adapter runs, with a
// Pod that asks for two devices of half a share and an allocation that gives them.
func TestAnnotationAdapter_KeepsTheAdapterPromises(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n", Annotations: map[string]string{CountAnnotationKey: "3"}}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Annotations: map[string]string{
		MilliAnnotationKey: "500", CountAnnotationKey: "2",
	}}}
	adaptertest.Check(t, NewAnnotationAdapter(), adaptertest.Case{
		Node:       node,
		Pod:        pod,
		Allocation: definition.NewResources(map[string]int64{"gpu-0": 500, "gpu-2": 500}),
	})
}

func TestAnnotationAdapter_RequestDetailListsOneShareForEachRequestedDevice(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{MilliAnnotationKey: "500", CountAnnotationKey: "2"}}}
	detail, err := NewAnnotationAdapter().RequestDetail(pod)
	if err != nil {
		t.Fatalf("RequestDetail: %v", err)
	}
	if got, want := string(detail.JSON()), `["500","500"]`; got != want {
		t.Errorf("RequestDetail = %s, want %s", got, want)
	}
}

func TestAnnotationAdapter_AllocationRejectsDevicesThatDoNotMatchTheRequestedShares(t *testing.T) {
	a := NewAnnotationAdapter()
	detail, _ := definition.NewRequestDetail([]string{"500", "500"})
	if err := a.Satisfies(detail, definition.NewResources(map[string]int64{"gpu-0": 500})); err == nil {
		t.Errorf("Satisfies returned no error for one device against a request of two")
	}
	if err := a.Satisfies(detail, definition.NewResources(map[string]int64{"gpu-0": 500, "gpu-1": 400})); err == nil {
		t.Errorf("Satisfies returned no error for a share that differs from the request")
	}
}
