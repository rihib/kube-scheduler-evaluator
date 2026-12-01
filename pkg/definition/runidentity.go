package definition

// RunIdentity identifies one run (one scenario, one iteration) in the transition record
// (research.md section 11.5). The evaluator cannot derive this itself: it does not know
// how the input was produced or how the scheduler profile was configured, so the caller
// (the program that runs the evaluator) supplies it.
type RunIdentity struct {
	// InputID identifies the input this run was given.
	InputID string
	// Seed is the random seed the caller used to produce the input.
	Seed string
	// CallerCommit is the commit of the caller's program that runs this evaluation.
	CallerCommit string
	// SchedulerProfile describes the scheduler configuration used for this run.
	SchedulerProfile string
	// Params are the key-values that describe the input and the settings of the run.
	// The evaluator copies them into the record and never reads them.
	Params map[string]string
}
