package definition

import (
	"reflect"
	"testing"
)

func TestResources_EqualRegardlessOfOrderOfConstruction(t *testing.T) {
	a := NewResources(map[string]int64{"cpu": 1000, "memory": 2048})
	b := NewResources(map[string]int64{"memory": 2048, "cpu": 1000})
	if a != b {
		t.Errorf("a == b is false for the same quantities: %v vs %v", a, b)
	}
}

func TestResources_AZeroQuantityIsTheSameAsAnAbsentName(t *testing.T) {
	a := NewResources(map[string]int64{"cpu": 1000, "nvidia.com/gpu": 0})
	b := NewResources(map[string]int64{"cpu": 1000})
	if a != b {
		t.Errorf("a == b is false although a only adds a zero quantity: %v vs %v", a, b)
	}
}

func TestResources_CanBeAMapKey(t *testing.T) {
	counts := map[Resources]int{}
	counts[NewResources(map[string]int64{"cpu": 500})]++
	counts[NewResources(map[string]int64{"cpu": 500})]++
	counts[NewResources(map[string]int64{"cpu": 600})]++
	if got := counts[NewResources(map[string]int64{"cpu": 500})]; got != 2 {
		t.Errorf("count of the cpu=500 key = %d, want 2", got)
	}
}

func TestResources_GetReturnsTheQuantityOrZero(t *testing.T) {
	r := NewResources(map[string]int64{"cpu": 1500})
	if got := r.Get("cpu"); got != 1500 {
		t.Errorf("Get(cpu) = %d, want 1500", got)
	}
	if got := r.Get("memory"); got != 0 {
		t.Errorf("Get(memory) = %d, want 0", got)
	}
}

func TestResources_NamesAreSortedAndSkipZeroQuantities(t *testing.T) {
	r := NewResources(map[string]int64{"memory": 1, "cpu": 2, "a/b": 0, "lane:0": 3})
	want := []string{"cpu", "lane:0", "memory"}
	if got := r.Names(); !reflect.DeepEqual(got, want) {
		t.Errorf("Names() = %v, want %v", got, want)
	}
}

func TestResources_MapReturnsACopy(t *testing.T) {
	r := NewResources(map[string]int64{"cpu": 1000})
	m := r.Map()
	m["cpu"] = 1
	if got := r.Get("cpu"); got != 1000 {
		t.Errorf("Get(cpu) = %d after changing the returned map, want 1000", got)
	}
}

func TestResources_AddSumsNameWise(t *testing.T) {
	a := NewResources(map[string]int64{"cpu": 1000, "memory": 10})
	b := NewResources(map[string]int64{"cpu": 500, "lane:0": 700})
	want := NewResources(map[string]int64{"cpu": 1500, "memory": 10, "lane:0": 700})
	if got := a.Add(b); got != want {
		t.Errorf("Add = %v, want %v", got, want)
	}
}

func TestResources_SubSubtractsNameWiseAndMayGoNegative(t *testing.T) {
	a := NewResources(map[string]int64{"cpu": 1000, "memory": 10})
	b := NewResources(map[string]int64{"cpu": 400, "lane:0": 700})
	want := NewResources(map[string]int64{"cpu": 600, "memory": 10, "lane:0": -700})
	if got := a.Sub(b); got != want {
		t.Errorf("Sub = %v, want %v", got, want)
	}
}

func TestResources_SubOfTheSameQuantitiesEqualsTheEmptyValue(t *testing.T) {
	a := NewResources(map[string]int64{"cpu": 1000})
	if got := a.Sub(a); got != (Resources{}) || !got.IsZero() {
		t.Errorf("a.Sub(a) = %v, want the zero Resources", got)
	}
}

func TestResources_FirstExceedingNamesTheFirstQuantityOverAvailable(t *testing.T) {
	need := NewResources(map[string]int64{"cpu": 1000, "lane:0": 600, "memory": 5000})
	avail := NewResources(map[string]int64{"cpu": 1000, "lane:0": 500, "memory": 1})
	name, ok := need.FirstExceeding(avail)
	if !ok || name != "lane:0" {
		t.Errorf("FirstExceeding = (%q, %v), want (lane:0, true)", name, ok)
	}
}

func TestResources_FirstExceedingIsFalseWhenEverythingFits(t *testing.T) {
	need := NewResources(map[string]int64{"cpu": 1000})
	avail := NewResources(map[string]int64{"cpu": 1000, "memory": 1})
	if name, ok := need.FirstExceeding(avail); ok {
		t.Errorf("FirstExceeding = (%q, true), want false: the request fits exactly", name)
	}
}

func TestResources_FirstExceedingTreatsAnAbsentAvailableNameAsZero(t *testing.T) {
	need := NewResources(map[string]int64{"nvidia.com/gpu": 1})
	if name, ok := need.FirstExceeding(NewResources(nil)); !ok || name != "nvidia.com/gpu" {
		t.Errorf("FirstExceeding = (%q, %v), want (nvidia.com/gpu, true)", name, ok)
	}
}

func TestResources_StringListsNameQuantityPairsInOrder(t *testing.T) {
	r := NewResources(map[string]int64{"memory": 2, "cpu": 1})
	if got, want := r.String(), "cpu=1 memory=2"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}
