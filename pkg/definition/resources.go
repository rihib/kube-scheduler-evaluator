package definition

// Resources is a set of named quantities (cpu in millicores, every other name as the
// integer kube-scheduler uses for it). It is a comparable value: two Resources with the
// same quantities are equal under ==, whatever order they were built in, and it can be a
// map key.
type Resources struct {
	encoded string
}

// NewResources returns the Resources holding quantities. A name with quantity 0 is the
// same as a name that is absent.
func NewResources(quantities map[string]int64) Resources { return Resources{} }

// Get returns the quantity of name, 0 if there is none.
func (r Resources) Get(name string) int64 { return 0 }

// Names returns the names that have a non-zero quantity, in sorted order.
func (r Resources) Names() []string { return nil }

// Map returns a copy of the quantities, keyed by name.
func (r Resources) Map() map[string]int64 { return nil }

// Add returns the name-wise sum of r and other.
func (r Resources) Add(other Resources) Resources { return Resources{} }

// Sub returns the name-wise difference of r and other. A quantity may go negative.
func (r Resources) Sub(other Resources) Resources { return Resources{} }

// FirstExceeding returns the first name (in sorted order) whose quantity in r is larger
// than the quantity in available, or ok == false if r fits within available.
func (r Resources) FirstExceeding(available Resources) (name string, ok bool) { return "", false }

// IsZero reports whether r holds no quantity.
func (r Resources) IsZero() bool { return false }

// String renders r for messages, as name=quantity pairs in sorted order.
func (r Resources) String() string { return "" }
