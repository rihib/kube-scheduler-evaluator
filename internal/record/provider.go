package record

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/internal/evaluatorversion"
)

type fileWriter struct {
	f   *os.File
	enc *json.Encoder
}

func (w *fileWriter) WriteLine(v any) error {
	if err := w.enc.Encode(v); err != nil {
		return fmt.Errorf("record.fileWriter.WriteLine: %w", err)
	}
	return nil
}

func (w *fileWriter) Close() error {
	return w.f.Close()
}

// NewFileWriterFactory returns a WriterFactory that creates one JSONL file per run
// under dir. The file name identifies the run and carries a nanosecond timestamp, and
// the file is opened exclusively, so that two runs of the same scenario and iteration
// (a repeated run, or two processes that happen to start within the same evaluationID's
// second) fail loudly with a file-exists error instead of one silently overwriting the
// other's record.
func NewFileWriterFactory(dir string) WriterFactory {
	return func(info RunInfo) (Writer, error) {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("record.NewFileWriterFactory: failed to create directory %q: %w", dir, err)
		}
		name := fmt.Sprintf("%s-%s-iteration%d-%d.jsonl", info.EvaluationID, info.ScenarioID, info.Iteration, time.Now().UnixNano())
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return nil, fmt.Errorf("record.NewFileWriterFactory: failed to create file %q: %w", name, err)
		}
		return &fileWriter{f: f, enc: json.NewEncoder(f)}, nil
	}
}

// EvaluatorVersion returns the evaluator's own version (a commit, or a tag's name),
// regardless of whether the running binary is this module's own build or imports this
// module as a dependency (evaluatorversion.FromBuildInfo decides it).
//
// When the evaluator itself is the main module but the build information carries no
// commit (a "go test" binary of this module), it asks git directly, which gives the
// right answer only because the test runs inside the evaluator's own repository.
func EvaluatorVersion() (string, error) {
	if info, ok := debug.ReadBuildInfo(); ok {
		version, found, err := evaluatorversion.FromBuildInfo(info)
		if err != nil {
			return "", err
		}
		if found {
			return version, nil
		}
	}
	out, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		return "", fmt.Errorf("record.EvaluatorVersion: build info has no usable vcs.revision, and git rev-parse HEAD failed: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// HardwareInfo returns a short description of the machine running the evaluator.
// The hostname is informational only, so a failure to read it does not fail the whole
// run; it is logged instead of being silently replaced, so the reason is not lost.
func HardwareInfo() (string, error) {
	hostname, err := os.Hostname()
	if err != nil {
		slog.Warn("record.HardwareInfo: failed to get hostname", "error", err)
		hostname = "unknown"
	}
	return fmt.Sprintf("os=%s arch=%s cpus=%d hostname=%s", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), hostname), nil
}
