// Package evaluatorversion decides which version of the evaluator a running binary
// contains, from the binary's build information.
package evaluatorversion

import (
	"fmt"
	"regexp"
	"runtime/debug"
)

// ModulePath is this module's own import path, used to tell whether a binary is the
// evaluator (built from this repository) or imports it as a dependency.
const ModulePath = "github.com/pfnet/kube-scheduler-evaluator"

// placeholderPseudoVersion is the pseudo-version shape the go command writes for a
// module that only a replace directive brings into the build. It parses as a
// pseudo-version but points at no commit.
const placeholderPseudoVersion = "v0.0.0-00010101000000-000000000000"

var (
	// pseudoVersionPattern matches a Go pseudo-version, whose last two fields are the
	// commit's timestamp and the 12-character prefix of its hash (go.dev/ref/mod).
	pseudoVersionPattern = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+-(?:[0-9A-Za-z.-]+\.)?[0-9]{14}-([0-9a-f]{12})$`)
	// tagPattern matches a semantic version, which is what a tag of this module is named.
	tagPattern = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)
)

// FromBuildInfo reads the evaluator's own version out of one build information value.
//
//   - The evaluator is the main module: the commit of the build (vcs.revision), with
//     found = false when the build information carries none (a "go test" binary), so
//     that the caller can ask git instead.
//   - The evaluator is a dependency: the version the main module pins it at, taking
//     the replacement's version when the fork is pinned through a replace directive.
//     A pseudo-version gives the commit in it, and a tag gives the tag's name.
//
// It fails when the evaluator is a dependency whose version is neither, because a
// record that names no version cannot tell which evaluator produced it.
func FromBuildInfo(info *debug.BuildInfo) (version string, found bool, err error) {
	if info.Main.Path == ModulePath {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				return s.Value, true, nil
			}
		}
		return "", false, nil
	}
	for _, dep := range info.Deps {
		if dep.Path != ModulePath {
			continue
		}
		pinned := dep.Version
		if dep.Replace != nil {
			pinned = dep.Replace.Version
		}
		if pinned == placeholderPseudoVersion {
			return "", false, fmt.Errorf("evaluatorversion: the main module %s pins %s at no version of it (%q); pin it at a tag or a pseudo-version", info.Main.Path, ModulePath, pinned)
		}
		if m := pseudoVersionPattern.FindStringSubmatch(pinned); m != nil {
			return m[1], true, nil
		}
		if tagPattern.MatchString(pinned) {
			return pinned, true, nil
		}
		return "", false, fmt.Errorf("evaluatorversion: the main module %s pins %s at %q, which is neither a tag nor a pseudo-version", info.Main.Path, ModulePath, pinned)
	}
	return "", false, fmt.Errorf("evaluatorversion: %s is not among the main module %s's dependencies", ModulePath, info.Main.Path)
}
