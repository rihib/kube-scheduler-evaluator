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
	// SchedulerSpec names which scheduler runs this Scenario's runs (units/U04.md:
	// kube-scheduler, or a Scheduler port implementation instead of it).
	SchedulerSpec() SchedulerSpec
	// RunIdentity returns the information that identifies each run of this scenario
	// in the transition record (research.md section 11.5). The evaluator cannot derive
	// this itself: it does not know how the input was produced or how the scheduler
	// profile was configured, so the caller supplies it.
	RunIdentity() RunIdentity
}

// NewScenario creates a new Scenario instance that runs with kube-scheduler.
func NewScenario(
	scenarioID string, iteration int, generator func(chan<- Event),
	registry runtime.Registry, identity RunIdentity, opts ...scheduler.Option,
) Scenario {
	return newScenario(scenarioID, iteration, generator, KubeSchedulerSpec{Registry: registry, Options: opts}, identity)
}

// NewCustomSchedulerScenario creates a new Scenario that runs with a Scheduler other
// than kube-scheduler (units/U04.md), instead of a registry and kube-scheduler options.
// newScheduler is called once at the start of each run (each iteration), so a
// Scheduler's own state never carries over from the previous run.
func NewCustomSchedulerScenario(
	scenarioID string, iteration int, generator func(chan<- Event),
	newScheduler func() (Scheduler, error), identity RunIdentity,
) Scenario {
	return newScenario(scenarioID, iteration, generator, CustomSchedulerSpec{New: newScheduler}, identity)
}

func newScenario(
	scenarioID string, iteration int, generator func(chan<- Event),
	spec SchedulerSpec, identity RunIdentity,
) Scenario {
	matched, err := regexp.MatchString(`^[a-zA-Z][a-zA-Z0-9-]*$`, scenarioID)
	if err != nil {
		panic(err)
	}
	if !matched {
		panic(fmt.Sprintf("scenarioID '%s' must start with an alphabet and contain only alphanumeric characters or hyphens", scenarioID))
	}
	return &scenario{
		scenarioID:    fmt.Sprintf("scenario-%s", scenarioID),
		iteration:     iteration,
		generator:     generator,
		schedulerSpec: spec,
		runIdentity:   identity,
	}
}

type scenario struct {
	scenarioID    string
	iteration     int
	generator     func(chan<- Event)
	schedulerSpec SchedulerSpec
	runIdentity   RunIdentity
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

// SchedulerSpec is a closed sum type naming which scheduler runs a Scenario's runs
// (decisions.md "Scenario のスケジューラの指定は、閉じた和型にする"): KubeSchedulerSpec
// or CustomSchedulerSpec.
type SchedulerSpec interface {
	isSchedulerSpec()
}

// KubeSchedulerSpec runs a Scenario's runs with kube-scheduler.
type KubeSchedulerSpec struct {
	Registry runtime.Registry // nil runs with only the in-tree plugins
	Options  []scheduler.Option
}

func (KubeSchedulerSpec) isSchedulerSpec() {}

// CustomSchedulerSpec runs a Scenario's runs with a Scheduler other than kube-scheduler
// (units/U04.md), internal execution mode only (decisions.md "外部実行モードは、この口
// の対象にしない").
type CustomSchedulerSpec struct {
	// New is called once at the start of each run (each iteration), so that a
	// Scheduler's own state never carries over from the previous run.
	New func() (Scheduler, error)
}

func (CustomSchedulerSpec) isSchedulerSpec() {}
