package scenario

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/internal/clock"
	"github.com/pfnet/kube-scheduler-evaluator/internal/cluster"
	"github.com/pfnet/kube-scheduler-evaluator/internal/consts"
	"github.com/pfnet/kube-scheduler-evaluator/internal/event"
	"github.com/pfnet/kube-scheduler-evaluator/internal/metric"
	metricpoint "github.com/pfnet/kube-scheduler-evaluator/internal/metric/point"
	"github.com/pfnet/kube-scheduler-evaluator/internal/util"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

type Manager interface {
	Run(context.Context) error
}

// ErrCustomSchedulerInExternalMode is returned by Run when a Scenario asks for a
// Scheduler of its own (definition.CustomSchedulerSpec) in external execution mode, where
// there is nowhere to run it. It is a named error so that a caller — and this package's
// own test — can tell this refusal apart from the other ways external mode's own setup
// fails.
var ErrCustomSchedulerInExternalMode = errors.New("a CustomSchedulerSpec cannot run in external execution mode")

func NewManager(
	ctx context.Context,
	s definition.Scenario,
	c consts.Consts,
	resourceManager cluster.Manager,
	metricManager metric.Manager,
) Manager {
	return &manager{
		consts:              c,
		metricManager:       metricManager,
		nextEventDefinition: s.NextEvent,
		resourceManager:     resourceManager,
		schedulerSpec:       s.SchedulerSpec(),
		runIdentity:         s.RunIdentity(),
	}
}

type manager struct {
	consts              consts.Consts
	metricManager       metric.Manager
	nextEventDefinition nextEventDefinitionFn
	resourceManager     cluster.Manager
	nextEventID         int
	nextDefinitionID    int
	userDefinedEvent    event.Event
	nextRelativeTime    time.Duration
	schedulerSpec       definition.SchedulerSpec
	runIdentity         definition.RunIdentity
}

type nextEventDefinitionFn func(context.Context) <-chan definition.Event

// Run runs one iteration of the scenario. The returned error joins the scenario's own
// error with the error of stopping the cluster, which closes this run's transition
// record: a run whose record is incomplete must not be reported as a success
// (cluster.StopCluster), and neither failure may hide the other.
func (m *manager) Run(ctx context.Context) (err error) {
	slog.InfoContext(ctx, "start new scenario")

	// Stop the informers and the scheduler of this run, so that they do not record the following runs.
	defer func() {
		err = errors.Join(err, cluster.StopCluster(ctx, m.resourceManager))
	}()
	if !m.consts.IsExternalMode() {
		if err := cluster.InitCluster(ctx, m.resourceManager, m.schedulerSpec, m.runIdentity); err != nil {
			return err
		}
	} else {
		// A CustomSchedulerSpec is internal execution mode only (units/U04.md "外部実
		// 行モードは、この口の対象にしない"): InitClusterExternalMode has nowhere to
		// run it (external mode's real cluster runs its own real kube-scheduler), so
		// running it anyway would silently ignore the Scheduler the caller asked for,
		// reporting the real kube-scheduler's placements as a success.
		if _, ok := m.schedulerSpec.(definition.CustomSchedulerSpec); ok {
			return fmt.Errorf("scenario.Run: %w", ErrCustomSchedulerInExternalMode)
		}
		if err := cluster.InitClusterExternalMode(ctx, m.resourceManager); err != nil {
			return err
		}
	}

	ch := m.nextEventDefinition(ctx)
	var i int
	retryCount, maxRetry, backoff := 0, 3, 15*time.Second
	for {
		slog.DebugContext(ctx, fmt.Sprintf("next scenario loop %d", i))
		i++
		// When a Pod is deleted, another Pod may be scheduled in the freed space,
		// and the deletion time of that Pod may be earlier than the userDefinedEvent.
		// Therefore, it is necessary to retrieve podsToBeDeleted every time a Pod is deleted.
		if m.userDefinedEvent != nil {
			deleteEvent, err := m.nextDeleteEventsBefore(ctx, m.userDefinedEvent)
			if err != nil {
				return err
			}
			if deleteEvent != nil {
				slog.DebugContext(ctx, "there is a delete event before user defined event")
				retryCount, maxRetry, backoff = 0, 3, 15*time.Second // reset when making progress
				if err := m.processEvent(ctx, deleteEvent); err != nil {
					return err
				}
				continue
			}
			if m.userDefinedEvent.EventType() == definition.EventTypeFinish {
				slog.InfoContext(ctx, "finish event reached, finishing scenario")
				isRemaining, err := m.resourceManager.IsAnyPodsRemaining()
				if err != nil {
					return err
				}
				// Retry in case it takes time for a Pending pod to transition to the Running state.
				if isRemaining {
					if retryCount < maxRetry {
						slog.WarnContext(
							ctx, "there are remaining pods after finish event, retrying",
							"retryCount", retryCount,
						)
						time.Sleep(backoff)
						retryCount++
						backoff *= 2
						continue
					}
					return fmt.Errorf("scenario.Run: there are remaining pods after finish event, this is a bugs")
				}
				if m.resourceManager.IsAnyScheduledAtRemaining(ctx) {
					return fmt.Errorf("scenario.Run: there are remaining scheduledAt after finish event, this is a bugs")
				}
				if count := m.resourceManager.LengthOfPodsWithDeletedOwner(); count == 0 {
					slog.InfoContext(ctx, "no pods with deleted owner remaining")
				} else {
					slog.WarnContext(ctx, "podsWithDeletedOwner remaining", "count", count)
				}
				return nil
			}
			slog.DebugContext(ctx, "processing user defined event")
			if err := m.processEvent(ctx, m.userDefinedEvent); err != nil {
				return err
			}
			m.userDefinedEvent = nil
			continue
		}
		// TODO: With the current implementation, when m.userDefinedEvent != nil, even if ctx.Done() is triggered,
		// the process does not terminate immediately. Fix this.
		select {
		case <-ctx.Done():
			slog.DebugContext(ctx, "context cancelled while running scenario")
			return ctx.Err()
		case d, ok := <-ch:
			if !ok {
				return fmt.Errorf("no more event definitions without a finish event, this is a bug")
			}
			// definitionID in ctx is retained from when the definition is retrieved until it is applied.
			// During this period, a delete event unrelated to the definition may occur by NextDeleteEventsBefore.
			ctx = util.WithLogAttrs(ctx, "definitionID", m.allocateDefinitionID())
			e, err := m.newEventFromDefinition(d)
			if err != nil {
				return err
			}
			m.userDefinedEvent = e
		}
	}
}

func (m *manager) nextDeleteEventsBefore(ctx context.Context, e event.Event) (event.Event, error) {
	candidates, err := m.resourceManager.DeletionCandidatesOf(ctx, e.VirtualTimestamp())
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	deletePod := candidates[0]
	deletionTime := deletePod.DeletionTime()
	if deletionTime.Before(clock.VirtualTime()) {
		// Under high load, when fetching deletionCandidates, scheduledAt may not yet be registered and may be unobtainable.
		// As a countermeasure, retries are performed. However, if retrieval still fails, the pod is skipped to continue execution of the evaluation.
		// However, if scheduledAt is subsequently registered, the next retrieval may return a Pod with a deletionTime earlier than the current virtualTime.
		// To prevent errors in subsequent validations, the deletionTime is adjusted to match the current virtualTime.
		// However, since this deviates from the user-defined scenario, it is logged as an error.
		slog.ErrorContext(
			ctx, "scenario.nextDeleteEventsBefore: deletionTime is before current virtual time, this is not expected scenario. sorry!!",
			"oldDeletionTime", deletionTime,
			"newDeletionTime", clock.VirtualTime(),
		)
		deletionTime = clock.VirtualTime()
	}
	deleteEvent, err := event.NewEvent(
		definition.EventTypeDelete,
		deletePod.Pod(),
		deletionTime,
	)
	if err != nil {
		return nil, err
	}
	// This delete event comes from the Pod's execution duration elapsing, not from a
	// scenario-defined deletion or a preemption, so it records as "complete" rather
	// than "delete" (research.md section 11.5, units/U01.md).
	deleteEvent.SetCompletion(true)
	return deleteEvent, nil
}

func (m *manager) processEvent(ctx context.Context, e event.Event) error {
	if e.VirtualTimestamp().Before(clock.VirtualTime()) {
		return fmt.Errorf("scenario.processEvent: event's virtual time is before current virtual time, this is a bug. event: %v, current: %v", e.VirtualTimestamp(), clock.VirtualTime())
	}
	clock.SetVirtualTime(e.VirtualTimestamp())
	slog.DebugContext(
		ctx, "virtual clock updated",
		"virtualTime", clock.VirtualTime(),
		"updatedAt", clock.UpdatedAt(),
	)
	e.SetEventID(m.allocateEventID())
	if err := m.resourceManager.ProcessEvent(ctx, e); err != nil {
		return err
	}
	if err := m.resourceManager.WaitForScheduler(ctx); err != nil {
		return err
	}

	runningPods, err := m.resourceManager.ListPodsByPhase(corev1.PodRunning)
	if err != nil {
		return err
	}
	pendingPods, err := m.resourceManager.ListPodsByPhase(corev1.PodPending)
	if err != nil {
		return err
	}
	now := time.Now()
	point, err := metricpoint.NewPodCountMetricPoint(
		m.consts.UserID(),
		m.consts.EvaluationID(),
		m.metricManager.ScenarioID(),
		m.metricManager.Iteration(),
		len(runningPods),
		len(pendingPods),
		clock.VirtualTime(),
		now,
	)
	if err != nil {
		return err
	}
	m.metricManager.Record(point)
	slog.InfoContext(
		ctx, "found running pods and pending pods",
		"running pods count", len(runningPods),
		"pending pods count", len(pendingPods),
	)

	return nil
}

func (m *manager) allocateDefinitionID() int {
	id := m.nextDefinitionID
	m.nextDefinitionID++
	return id
}

func (m *manager) allocateEventID() int {
	id := m.nextEventID
	m.nextEventID++
	return id
}

func (m *manager) newEventFromDefinition(d definition.Event) (event.Event, error) {
	if d.EventType() == definition.EventTypeFinish {
		m.nextRelativeTime = time.Duration(math.MaxInt)
	} else {
		if m.nextRelativeTime >= time.Duration(math.MaxInt)-d.Interval() {
			return nil, fmt.Errorf("scenario.newEventFromDefinition: relativeTime would overflow")
		}
		m.nextRelativeTime += d.Interval()
	}
	return event.NewEvent(
		d.EventType(),
		d.Object(),
		m.consts.StartedAt().Add(m.nextRelativeTime),
	)
}
