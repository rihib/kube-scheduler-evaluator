// Package evaluatorversion decides which version of the evaluator a running binary
// contains, from the binary's build information.
package evaluatorversion

import "runtime/debug"

// ModulePath is this module's own import path, used to tell whether a binary is the
// evaluator (built from this repository) or imports it as a dependency.
const ModulePath = "github.com/pfnet/kube-scheduler-evaluator"

// FromBuildInfo reads the evaluator's version out of one build information value.
func FromBuildInfo(info *debug.BuildInfo) (version string, found bool, err error) {
	return "", false, nil
}
