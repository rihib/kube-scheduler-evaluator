package scenario

import (
	"context"
	"errors"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator/internal/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// externalModeConsts is a consts.Consts that reports external execution mode. Run's
// external-mode branch rejects a CustomSchedulerSpec before reading anything else of
// consts, so embedding the interface as nil and overriding only IsExternalMode is enough
// for that branch (and makes any other call a nil-panic rather than a silently defaulted
// value).
type externalModeConsts struct {
	consts.Consts
}

func (externalModeConsts) IsExternalMode() bool { return true }

// TestRun_RejectsACustomSchedulerSpecInExternalExecutionMode covers units/U04.md "外部実
// 行モードは、この口の対象にしない": external mode's real cluster runs its own real
// kube-scheduler, so a run asked for a Scheduler of its own must fail rather than report
// the real kube-scheduler's placements as that Scheduler's result.
func TestRun_RejectsACustomSchedulerSpecInExternalExecutionMode(t *testing.T) {
	// resourceManager stays nil: the deferred cluster.StopCluster ignores a Manager that
	// is neither of its own two implementations, and this branch returns before anything
	// else touches it.
	m := &manager{
		consts:        externalModeConsts{},
		schedulerSpec: definition.CustomSchedulerSpec{New: func() (definition.Scheduler, error) { return nil, nil }},
	}
	// The error must be this refusal in particular: external mode's own setup
	// (InitClusterExternalMode) fails on this hand-built manager too, so "any error" would
	// not tell the two apart.
	if err := m.Run(context.Background()); !errors.Is(err, ErrCustomSchedulerInExternalMode) {
		t.Errorf("manager.Run error = %v, want one matching ErrCustomSchedulerInExternalMode: the Scheduler cannot run there, so the run must not be reported as a success", err)
	}
}
