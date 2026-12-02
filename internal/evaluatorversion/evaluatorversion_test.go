package evaluatorversion

import (
	"runtime/debug"
	"testing"
)

const callerModule = "github.com/example/caller"

// replaced returns the build information of a caller that pins the evaluator's fork
// through a replace directive, which the fork's differing repository URL requires.
func replaced(required, replacement string) *debug.BuildInfo {
	return &debug.BuildInfo{
		Main: debug.Module{Path: callerModule},
		Deps: []*debug.Module{{
			Path:    ModulePath,
			Version: required,
			Replace: &debug.Module{Path: "github.com/example/fork", Version: replacement},
		}},
	}
}

func TestFromBuildInfo(t *testing.T) {
	const placeholder = "v0.0.0-00010101000000-000000000000"

	t.Run("the evaluator itself is the main module, so the commit of the build is the version", func(t *testing.T) {
		version, found, err := FromBuildInfo(&debug.BuildInfo{
			Main:     debug.Module{Path: ModulePath},
			Settings: []debug.BuildSetting{{Key: "vcs.revision", Value: "abc123"}},
		})
		if err != nil {
			t.Fatalf("FromBuildInfo: %v", err)
		}
		if !found || version != "abc123" {
			t.Errorf("got (%q, %v), want (\"abc123\", true)", version, found)
		}
	})

	t.Run("the main module has no vcs.revision, so the caller is told to look elsewhere", func(t *testing.T) {
		version, found, err := FromBuildInfo(&debug.BuildInfo{Main: debug.Module{Path: ModulePath}})
		if err != nil {
			t.Fatalf("FromBuildInfo: %v", err)
		}
		if found {
			t.Errorf("got (%q, true), want found = false so that the caller falls back to git", version)
		}
	})

	t.Run("a caller pins the fork at a pseudo-version, so the version is the commit in it", func(t *testing.T) {
		version, found, err := FromBuildInfo(replaced(placeholder, "v0.0.0-20261121153000-0123456789ab"))
		if err != nil {
			t.Fatalf("FromBuildInfo: %v", err)
		}
		if !found || version != "0123456789ab" {
			t.Errorf("got (%q, %v), want (\"0123456789ab\", true)", version, found)
		}
	})

	t.Run("a pseudo-version that follows a tag also names a commit", func(t *testing.T) {
		version, _, err := FromBuildInfo(replaced(placeholder, "v1.2.4-0.20261121153000-0123456789ab"))
		if err != nil {
			t.Fatalf("FromBuildInfo: %v", err)
		}
		if version != "0123456789ab" {
			t.Errorf("got %q, want \"0123456789ab\"", version)
		}
	})

	t.Run("a caller pins the fork at a tag, so the version is the tag's name", func(t *testing.T) {
		version, found, err := FromBuildInfo(replaced(placeholder, "v1.2.3"))
		if err != nil {
			t.Fatalf("FromBuildInfo: %v", err)
		}
		if !found || version != "v1.2.3" {
			t.Errorf("got (%q, %v), want (\"v1.2.3\", true)", version, found)
		}
	})

	t.Run("a tag with a pre-release suffix is still a tag", func(t *testing.T) {
		version, _, err := FromBuildInfo(replaced(placeholder, "v1.2.3-rc.1"))
		if err != nil {
			t.Fatalf("FromBuildInfo: %v", err)
		}
		if version != "v1.2.3-rc.1" {
			t.Errorf("got %q, want \"v1.2.3-rc.1\"", version)
		}
	})

	t.Run("a caller requires the evaluator at a tag without a replace directive", func(t *testing.T) {
		version, _, err := FromBuildInfo(&debug.BuildInfo{
			Main: debug.Module{Path: callerModule},
			Deps: []*debug.Module{{Path: ModulePath, Version: "v1.2.3"}},
		})
		if err != nil {
			t.Fatalf("FromBuildInfo: %v", err)
		}
		if version != "v1.2.3" {
			t.Errorf("got %q, want \"v1.2.3\"", version)
		}
	})

	for name, bi := range map[string]*debug.BuildInfo{
		"the version is the placeholder the go command writes for a replaced module": replaced(placeholder, placeholder),
		"the version is empty (a module replaced by a directory)":                    replaced(placeholder, ""),
		"the version is a development build":                                         replaced(placeholder, "(devel)"),
		"the version is not a version at all":                                        replaced(placeholder, "main"),
		"the evaluator is not among the main module's dependencies":                  {Main: debug.Module{Path: callerModule}},
	} {
		t.Run("no version can be told when "+name, func(t *testing.T) {
			version, _, err := FromBuildInfo(bi)
			if err == nil {
				t.Errorf("FromBuildInfo returned %q without an error, want an error", version)
			}
		})
	}
}
