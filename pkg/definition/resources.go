package definition

import (
	"sort"
	"strconv"
	"strings"
)

// Resources is a set of named quantities (cpu in millicores, every other name as the
// integer kube-scheduler uses for it). It is a comparable value: two Resources with the
// same quantities are equal under ==, whatever order they were built in, and it can be a
// map key.
type Resources struct {
	// encoded holds "name\x00quantity\x00" for each non-zero quantity, in name order,
	// which is what makes equal quantities compare equal.
	encoded string
}

const resourcesSeparator = "\x00"

// NewResources returns the Resources holding quantities. A name with quantity 0 is the
// same as a name that is absent.
func NewResources(quantities map[string]int64) Resources {
	names := make([]string, 0, len(quantities))
	for name, qty := range quantities {
		if qty != 0 {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		b.WriteString(name)
		b.WriteString(resourcesSeparator)
		b.WriteString(strconv.FormatInt(quantities[name], 10))
		b.WriteString(resourcesSeparator)
	}
	return Resources{encoded: b.String()}
}

// Get returns the quantity of name, 0 if there is none.
func (r Resources) Get(name string) int64 {
	for _, kv := range r.pairs() {
		if kv.name == name {
			return kv.quantity
		}
	}
	return 0
}

// Names returns the names that have a non-zero quantity, in sorted order.
func (r Resources) Names() []string {
	names := make([]string, 0)
	for _, kv := range r.pairs() {
		names = append(names, kv.name)
	}
	return names
}

// Map returns a copy of the quantities, keyed by name.
func (r Resources) Map() map[string]int64 {
	pairs := r.pairs()
	m := make(map[string]int64, len(pairs))
	for _, kv := range pairs {
		m[kv.name] = kv.quantity
	}
	return m
}

// Add returns the name-wise sum of r and other.
func (r Resources) Add(other Resources) Resources {
	m := r.Map()
	for _, kv := range other.pairs() {
		m[kv.name] += kv.quantity
	}
	return NewResources(m)
}

// Sub returns the name-wise difference of r and other. A quantity may go negative.
func (r Resources) Sub(other Resources) Resources {
	m := r.Map()
	for _, kv := range other.pairs() {
		m[kv.name] -= kv.quantity
	}
	return NewResources(m)
}

// FirstExceeding returns the first name (in sorted order) whose quantity in r is larger
// than the quantity in available, or ok == false if r fits within available.
func (r Resources) FirstExceeding(available Resources) (name string, ok bool) {
	avail := available.Map()
	for _, kv := range r.pairs() {
		if kv.quantity > avail[kv.name] {
			return kv.name, true
		}
	}
	return "", false
}

// IsZero reports whether r holds no quantity.
func (r Resources) IsZero() bool {
	return r.encoded == ""
}

// String renders r for messages, as name=quantity pairs in sorted order.
func (r Resources) String() string {
	pairs := r.pairs()
	parts := make([]string, len(pairs))
	for i, kv := range pairs {
		parts[i] = kv.name + "=" + strconv.FormatInt(kv.quantity, 10)
	}
	return strings.Join(parts, " ")
}

type resourcePair struct {
	name     string
	quantity int64
}

func (r Resources) pairs() []resourcePair {
	if r.encoded == "" {
		return nil
	}
	fields := strings.Split(strings.TrimSuffix(r.encoded, resourcesSeparator), resourcesSeparator)
	pairs := make([]resourcePair, 0, len(fields)/2)
	for i := 0; i+1 < len(fields); i += 2 {
		// encoded is only built by NewResources from int64 values, so this parse
		// cannot fail.
		qty, err := strconv.ParseInt(fields[i+1], 10, 64)
		if err != nil {
			panic("definition.Resources: corrupt encoding: " + err.Error())
		}
		pairs = append(pairs, resourcePair{name: fields[i], quantity: qty})
	}
	return pairs
}
