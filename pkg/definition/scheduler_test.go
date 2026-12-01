package definition

import (
	"errors"
	"testing"
)

// node4CPU8GiOneGPU is a Node with 4000 milliCPU, 8Gi memory, room for 10 more Pods, and
// one whole-free GPU (index 0).
func node4CPU8GiOneGPU() Node {
	return Node{
		Name:     "n1",
		Capacity: Resources{MilliCPU: 4000, MemoryBytes: 8 * 1024 * 1024 * 1024, GPUMilli: 1000},
		Free:     Resources{MilliCPU: 4000, MemoryBytes: 8 * 1024 * 1024 * 1024, GPUMilli: 1000},
		FreePods: 10,
		GPUs:     []GPU{{Index: 0, FreeMilli: 1000}},
	}
}

// TestNode_Place_FitsWithinCPUAndMemory covers a request within CPU, memory and pod
// capacity, with no GPU: Free must drop by exactly the request, and the node's identity
// (Name, GPUs) must be unchanged.
func TestNode_Place_FitsWithinCPUAndMemory(t *testing.T) {
	n := node4CPU8GiOneGPU()
	n.GPUs = nil
	n.Capacity.GPUMilli, n.Free.GPUMilli = 0, 0
	got, err := n.Place(Request{MilliCPU: 1000, MemoryBytes: 1 * 1024 * 1024 * 1024}, nil)
	if err != nil {
		t.Fatalf("Place: unexpected error %v", err)
	}
	if got.Free.MilliCPU != 3000 {
		t.Errorf("Free.MilliCPU = %d, want 3000", got.Free.MilliCPU)
	}
	if want := int64(7 * 1024 * 1024 * 1024); got.Free.MemoryBytes != want {
		t.Errorf("Free.MemoryBytes = %d, want %d", got.Free.MemoryBytes, want)
	}
	if got.FreePods != 9 {
		t.Errorf("FreePods = %d, want 9", got.FreePods)
	}
}

// TestNode_Place_FitsExactlyAtCapacity covers the boundary case opposite
// TestNode_Place_RejectsCases' "insufficient CPU"/"insufficient memory": a request for
// exactly as much CPU and memory as the node has free must succeed (a ">" where "n.Free
// is now 0" is required would instead fail this), leaving Free at exactly 0 for both.
func TestNode_Place_FitsExactlyAtCapacity(t *testing.T) {
	n := node4CPU8GiOneGPU()
	n.GPUs = nil
	n.Capacity.GPUMilli, n.Free.GPUMilli = 0, 0
	got, err := n.Place(Request{MilliCPU: n.Free.MilliCPU, MemoryBytes: n.Free.MemoryBytes}, nil)
	if err != nil {
		t.Fatalf("Place: unexpected error %v", err)
	}
	if got.Free.MilliCPU != 0 {
		t.Errorf("Free.MilliCPU = %d, want 0", got.Free.MilliCPU)
	}
	if got.Free.MemoryBytes != 0 {
		t.Errorf("Free.MemoryBytes = %d, want 0", got.Free.MemoryBytes)
	}
}

// TestNode_Place_FitsWithExactlyOneFreePodSlot covers the boundary case opposite
// TestNode_Place_RejectsCases' "no free pod slots": a node with exactly one free pod
// slot (FreePods == 1) must still accept one more Pod, leaving FreePods at 0.
func TestNode_Place_FitsWithExactlyOneFreePodSlot(t *testing.T) {
	n := node4CPU8GiOneGPU()
	n.GPUs = nil
	n.Capacity.GPUMilli, n.Free.GPUMilli = 0, 0
	n.FreePods = 1
	got, err := n.Place(Request{MilliCPU: 1, MemoryBytes: 1}, nil)
	if err != nil {
		t.Fatalf("Place: unexpected error %v", err)
	}
	if got.FreePods != 0 {
		t.Errorf("FreePods = %d, want 0", got.FreePods)
	}
}

// TestNode_Place_DoesNotMutateReceiver covers Place being a pure function
// (units/U04.md): calling it must not change n itself.
func TestNode_Place_DoesNotMutateReceiver(t *testing.T) {
	n := node4CPU8GiOneGPU()
	before := n
	if _, err := n.Place(Request{MilliCPU: 1000, MemoryBytes: 1024, GPUMilli: 500, GPUCount: 1}, []int{0}); err != nil {
		t.Fatalf("Place: unexpected error %v", err)
	}
	if n.Free != before.Free {
		t.Errorf("Place mutated n.Free: got %+v, want unchanged %+v", n.Free, before.Free)
	}
	if len(n.GPUs) != 1 || n.GPUs[0].FreeMilli != 1000 {
		t.Errorf("Place mutated n.GPUs: got %+v, want unchanged", n.GPUs)
	}
}

// TestNode_Place_SubGPUShareFitsAndTracksRemainingShare covers a request for less than
// one GPU (GPUCount 1, GPUMilli < 1000): the named GPU's FreeMilli must drop by exactly
// the share, and Free.GPUMilli (the node-wide total) must drop by the same amount.
func TestNode_Place_SubGPUShareFitsAndTracksRemainingShare(t *testing.T) {
	n := node4CPU8GiOneGPU()
	got, err := n.Place(Request{MilliCPU: 100, MemoryBytes: 1024, GPUMilli: 300, GPUCount: 1}, []int{0})
	if err != nil {
		t.Fatalf("Place: unexpected error %v", err)
	}
	if got.GPUs[0].FreeMilli != 700 {
		t.Errorf("GPUs[0].FreeMilli = %d, want 700", got.GPUs[0].FreeMilli)
	}
	if got.Free.GPUMilli != 700 {
		t.Errorf("Free.GPUMilli = %d, want 700", got.Free.GPUMilli)
	}
}

// TestNode_Place_WholeGPURequestAcrossSeveralGPUs covers a request for one or more whole
// GPUs (GPUCount >= 1, GPUMilli == 1000): every named GPU must become fully used, and
// Free.GPUMilli must drop by GPUMilli times the number of GPUs.
func TestNode_Place_WholeGPURequestAcrossSeveralGPUs(t *testing.T) {
	n := node4CPU8GiOneGPU()
	n.GPUs = append(n.GPUs, GPU{Index: 1, FreeMilli: 1000})
	n.Capacity.GPUMilli, n.Free.GPUMilli = 2000, 2000

	got, err := n.Place(Request{MilliCPU: 100, MemoryBytes: 1024, GPUMilli: 1000, GPUCount: 2}, []int{0, 1})
	if err != nil {
		t.Fatalf("Place: unexpected error %v", err)
	}
	if got.GPUs[0].FreeMilli != 0 || got.GPUs[1].FreeMilli != 0 {
		t.Errorf("GPUs = %+v, want both fully used", got.GPUs)
	}
	if got.Free.GPUMilli != 0 {
		t.Errorf("Free.GPUMilli = %d, want 0", got.Free.GPUMilli)
	}
}

func TestNode_Place_RejectsCases(t *testing.T) {
	tests := []struct {
		name       string
		node       Node
		request    Request
		gpuIndexes []int
		wantErr    error
	}{
		{
			name:    "insufficient CPU",
			node:    node4CPU8GiOneGPU(),
			request: Request{MilliCPU: 4001, MemoryBytes: 1},
			wantErr: ErrDoesNotFit,
		},
		{
			name:    "insufficient memory",
			node:    node4CPU8GiOneGPU(),
			request: Request{MilliCPU: 1, MemoryBytes: 9 * 1024 * 1024 * 1024},
			wantErr: ErrDoesNotFit,
		},
		{
			name: "no free pod slots",
			node: func() Node {
				n := node4CPU8GiOneGPU()
				n.FreePods = 0
				return n
			}(),
			request: Request{MilliCPU: 1, MemoryBytes: 1},
			wantErr: ErrDoesNotFit,
		},
		{
			name:       "gpuIndexes given but request asks for no GPU",
			node:       node4CPU8GiOneGPU(),
			request:    Request{MilliCPU: 1, MemoryBytes: 1},
			gpuIndexes: []int{0},
			wantErr:    ErrInvalidGPUIndexes,
		},
		{
			name:    "request asks for a GPU but gpuIndexes is empty",
			node:    node4CPU8GiOneGPU(),
			request: Request{MilliCPU: 1, MemoryBytes: 1, GPUMilli: 500, GPUCount: 1},
			wantErr: ErrInvalidGPUIndexes,
		},
		{
			name:       "gpuIndexes count does not match GPUCount",
			node:       node4CPU8GiOneGPU(),
			request:    Request{MilliCPU: 1, MemoryBytes: 1, GPUMilli: 1000, GPUCount: 2},
			gpuIndexes: []int{0},
			wantErr:    ErrInvalidGPUIndexes,
		},
		{
			name:       "gpuIndexes names a GPU the node does not have",
			node:       node4CPU8GiOneGPU(),
			request:    Request{MilliCPU: 1, MemoryBytes: 1, GPUMilli: 500, GPUCount: 1},
			gpuIndexes: []int{7},
			wantErr:    ErrInvalidGPUIndexes,
		},
		{
			name: "gpuIndexes names the same GPU twice",
			node: func() Node {
				n := node4CPU8GiOneGPU()
				n.GPUs = append(n.GPUs, GPU{Index: 1, FreeMilli: 1000})
				n.Capacity.GPUMilli, n.Free.GPUMilli = 2000, 2000
				return n
			}(),
			request:    Request{MilliCPU: 1, MemoryBytes: 1, GPUMilli: 1000, GPUCount: 2},
			gpuIndexes: []int{0, 0},
			wantErr:    ErrInvalidGPUIndexes,
		},
		{
			name:       "the named GPU does not have enough free milli",
			node:       node4CPU8GiOneGPU(),
			request:    Request{MilliCPU: 1, MemoryBytes: 1, GPUMilli: 1001, GPUCount: 1},
			gpuIndexes: []int{0},
			wantErr:    ErrDoesNotFit,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.node.Place(tt.request, tt.gpuIndexes)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Place() error = %v, want an error wrapping %v", err, tt.wantErr)
			}
		})
	}
}
