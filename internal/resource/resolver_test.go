package resource

import "testing"

func TestNewResolver_WithNoAdaptersReadsOnlyWhatKubernetesKnows(t *testing.T) {
	r, err := NewResolver(nil)
	if err != nil {
		t.Fatalf("NewResolver(nil): %v", err)
	}
	if got := len(r.Adapters()); got != 0 {
		t.Errorf("NewResolver(nil).Adapters() has %d adapters, want none", got)
	}
}
