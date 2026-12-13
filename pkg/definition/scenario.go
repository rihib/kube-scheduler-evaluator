package definition

import (
	"context"
	"fmt"
	"regexp"

	"k8s.io/kubernetes/pkg/scheduler"
	"k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// Scenario defines a sequence of events.
type Scenario interface {
	ScenarioID() string // ScenarioID returns the unique identifier of the scenario.
	Iteration() int     // Iteration returns the iteration number of the scenario.
	NextEvent(context.Context) <-chan Event
	// SchedulerSpec names which scheduler runs this Scenario's runs: kube-scheduler, or a
	// Scheduler port implementation instead of it.
	SchedulerSpec() SchedulerSpec
	// Adapters returns the adapters of this Scenario's runs (see WithAdapters).
	Adapters() []Adapter
	// RunIdentity returns the information that identifies each run of this scenario
	// in the transition record (research.md section 11.5). The evaluator cannot derive
	// this itself: it does not know how the input was produced or how the scheduler
	// profile was configured, so the caller supplies it.
	RunIdentity() RunIdentity
	// UnschedulablePolicy returns what a run does with a Pod no node can hold (see
	// WithUnschedulablePolicy).
	UnschedulablePolicy() UnschedulablePolicy
}

// ScenarioOption customizes a Scenario returned by NewScenario.
type ScenarioOption func(*scenario)

// WithAdapters sets the adapters of the Scenario's runs: zero or more, each for one kind
// of thing (an adapter's Kind), so two kinds are two adapters. A Scenario that sets
// none reads only the resources Kubernetes knows, and its record has no request_detail.
func WithAdapters(adapters ...Adapter) ScenarioOption {
	return func(s *scenario) { s.adapters = adapters }
}

// UnschedulablePolicy is what a run does with a Pod that the scheduler, once it has settled,
// has not placed.
type UnschedulablePolicy int

const (
	// WaitUnschedulable keeps the Pod waiting, so that it is placed when a node frees up.
	WaitUnschedulable UnschedulablePolicy = iota
	// RejectUnschedulable ends the Pod's task and records its instance as rejected.
	RejectUnschedulable
)

// WithUnschedulablePolicy sets what the Scenario's runs do with a Pod no node can hold.
// A Scenario that sets none keeps such a Pod waiting (WaitUnschedulable).
func WithUnschedulablePolicy(policy UnschedulablePolicy) ScenarioOption {
	return func(s *scenario) { s.unschedulablePolicy = policy }
}

// NewScenario creates a new Scenario instance. schedulerSpec names the scheduler that
// runs it: a KubeSchedulerSpec for kube-scheduler (with its registry and options), or a
// CustomSchedulerSpec for a Scheduler port implementation instead of it. A
// CustomSchedulerSpec's New is called once at the start of each run (each iteration), so a
// Scheduler's own state never carries over from the previous run.
func NewScenario(
	scenarioID string, iteration int, generator func(chan<- Event),
	identity RunIdentity, schedulerSpec SchedulerSpec, opts ...ScenarioOption,
) Scenario {
	matched, err := regexp.MatchString(`^[a-zA-Z][a-zA-Z0-9-]*$`, scenarioID)
	if err != nil {
		panic(err)
	}
	if !matched {
		panic(fmt.Sprintf("scenarioID '%s' must start with an alphabet and contain only alphanumeric characters or hyphens", scenarioID))
	}
	s := &scenario{
		scenarioID:    fmt.Sprintf("scenario-%s", scenarioID),
		iteration:     iteration,
		generator:     generator,
		schedulerSpec: schedulerSpec,
		runIdentity:   identity,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

type scenario struct {
	scenarioID    string
	iteration     int
	generator     func(chan<- Event)
	schedulerSpec SchedulerSpec
	runIdentity   RunIdentity
	adapters      []Adapter

	unschedulablePolicy UnschedulablePolicy
}

func (s *scenario) ScenarioID() string {
	return s.scenarioID
}

func (s *scenario) Iteration() int {
	return s.iteration
}

func (s *scenario) NextEvent(ctx context.Context) <-chan Event {
	ch := make(chan Event)
	go func() {
		defer close(ch)
		s.generator(ch)
		finish := newFinishEvent()
		ch <- finish
	}()
	return ch
}

func (s *scenario) SchedulerSpec() SchedulerSpec {
	return s.schedulerSpec
}

func (s *scenario) RunIdentity() RunIdentity {
	return s.runIdentity
}

func (s *scenario) UnschedulablePolicy() UnschedulablePolicy {
	return s.unschedulablePolicy
}

func (s *scenario) Adapters() []Adapter {
	return s.adapters
}

// SchedulerSpec is a closed sum type naming which scheduler runs a Scenario's runs:
// KubeSchedulerSpec or CustomSchedulerSpec.
type SchedulerSpec interface {
	isSchedulerSpec()
}

// KubeSchedulerSpec runs a Scenario's runs with kube-scheduler.
type KubeSchedulerSpec struct {
	Registry runtime.Registry // nil runs with only the in-tree plugins
	Options  []scheduler.Option
}

func (KubeSchedulerSpec) isSchedulerSpec() {}

// CustomSchedulerSpec runs a Scenario's runs with a Scheduler other than kube-scheduler,
// internal execution mode only: external execution mode runs a real cluster with its own
// real kube-scheduler, and has nowhere to run another one.
type CustomSchedulerSpec struct {
	// New is called once at the start of each run (each iteration), so that a
	// Scheduler's own state never carries over from the previous run.
	New func() (Scheduler, error)
}

func (CustomSchedulerSpec) isSchedulerSpec() {}
