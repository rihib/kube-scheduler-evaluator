package definition

import (
	"testing"
)

func TestRequestDetail_EqualForTheSameValueWhateverTheMapOrder(t *testing.T) {
	a, err := NewRequestDetail(map[string]int{"x": 1, "y": 2})
	if err != nil {
		t.Fatalf("NewRequestDetail: %v", err)
	}
	b, err := NewRequestDetail(map[string]int{"y": 2, "x": 1})
	if err != nil {
		t.Fatalf("NewRequestDetail: %v", err)
	}
	if a != b {
		t.Errorf("a == b is false for the same value: %s vs %s", a.JSON(), b.JSON())
	}
}

func TestRequestDetail_DifferentValuesAreNotEqual(t *testing.T) {
	a, _ := NewRequestDetail([]string{"500", "500"})
	b, _ := NewRequestDetail([]string{"500"})
	if a == b {
		t.Errorf("a == b is true for different values: %s", a.JSON())
	}
}

func TestRequestDetail_NilIsTheZeroValue(t *testing.T) {
	d, err := NewRequestDetail(nil)
	if err != nil {
		t.Fatalf("NewRequestDetail(nil): %v", err)
	}
	if d != (RequestDetail{}) || !d.IsZero() || d.JSON() != nil {
		t.Errorf("NewRequestDetail(nil) = %+v, want the zero value with no JSON", d)
	}
}

func TestRequestDetail_JSONIsTheValueAsJSON(t *testing.T) {
	d, err := NewRequestDetail([]string{"500", "500"})
	if err != nil {
		t.Fatalf("NewRequestDetail: %v", err)
	}
	if got, want := string(d.JSON()), `["500","500"]`; got != want {
		t.Errorf("JSON() = %s, want %s", got, want)
	}
	if d.IsZero() {
		t.Errorf("IsZero() = true for a detail with a value")
	}
}

func TestRequestDetail_DecodeReturnsTheValue(t *testing.T) {
	d, _ := NewRequestDetail([]string{"250", "750"})
	var got []string
	if err := d.Decode(&got); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(got) != 2 || got[0] != "250" || got[1] != "750" {
		t.Errorf("Decode = %v, want [250 750]", got)
	}
}

func TestRequestDetail_DecodeFailsForTheZeroValue(t *testing.T) {
	var got []string
	if err := (RequestDetail{}).Decode(&got); err == nil {
		t.Errorf("Decode of the zero value returned no error, want one")
	}
}

func TestRequestDetail_RejectsAValueThatCannotBeJSON(t *testing.T) {
	if _, err := NewRequestDetail(make(chan int)); err == nil {
		t.Errorf("NewRequestDetail(chan) returned no error, want one")
	}
}
