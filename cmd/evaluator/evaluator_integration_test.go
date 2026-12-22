//go:build integration

package evaluator

import (
	"bufio"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// TestRun_WritesOneRecordFilePerRun covers one real run of the evaluator:
// the record's output directory is real, and the computer information is real; only
// the evaluator commit is irrelevant here and left to its real implementation too,
// since it does not depend on any external resource. It checks that exactly one JSONL
// file is created, and that the real file.Writer preserves the same operation sequence
// the unit tests check through the Fake writer (create_task -> assign_node -> start ->
// complete -> release), so a divergence between the Fake and the real Writer (a dropped
// line, a reordering, a Close that truncates the file) would show up here instead of
// only in production.
func TestRun_WritesOneRecordFilePerRun(t *testing.T) {
	dir := t.TempDir()
	cfg := WithConfig(
		testUserID, "", "", "", false, slog.LevelError,
		WithRecordOutputDir(dir),
	)
	eval, err := New(
		cfg,
		WithMetricStores(),
		WithScenario("integration", 1, func(ch chan<- definition.Event) {
			ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
			ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("job", "1", 0, time.Second), 0)
		}, testIdentity(), definition.KubeSchedulerSpec{}),
	)
	if err != nil {
		t.Fatalf("evaluator.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if code := eval.Run(ctx); code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("failed to read output dir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected exactly one record file, got %d: %v", len(entries), entries)
	}

	f, err := os.Open(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatalf("failed to open record file: %v", err)
	}
	defer f.Close()

	var lines []map[string]any
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var line map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			t.Fatalf("line %d is not valid JSON: %v", len(lines)+1, err)
		}
		lines = append(lines, line)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("failed to scan record file: %v", err)
	}
	if len(lines) == 0 {
		t.Fatalf("record file has no header line")
	}
	header := lines[0]
	if _, ok := header["input"]; !ok {
		t.Errorf("header line has no input section: %v", header)
	}

	// findOps returns, in order, the seq of every transition line with the given operation.
	findOps := func(op string) []float64 {
		var seqs []float64
		for _, l := range lines[1:] {
			if l["operation"] == op {
				seqs = append(seqs, mustFloat(t, l["seq"], "seq"))
			}
		}
		return seqs
	}
	create, assign, start, complete, release := findOps("create_task"), findOps("assign_node"), findOps("start"), findOps("complete"), findOps("release")
	for name, seqs := range map[string][]float64{
		"create_task": create, "assign_node": assign, "start": start, "complete": complete, "release": release,
	} {
		if len(seqs) == 0 {
			t.Fatalf("no %s record found in the written file: %v", name, lines)
		}
	}
	if !(create[0] < assign[0] && assign[0] < start[0] && start[0] < complete[0] && complete[0] <= release[0]) {
		t.Errorf("records are not in the expected order: create=%v assign=%v start=%v complete=%v release=%v",
			create[0], assign[0], start[0], complete[0], release[0])
	}
}

// TestRun_FailsWhenRecordOutputDirIsUnwritable covers the evaluator reporting failure
// when it cannot write the record, instead of silently dropping it.
func TestRun_FailsWhenRecordOutputDirIsUnwritable(t *testing.T) {
	// A file, not a directory: os.MkdirAll inside the writer factory will fail on it.
	unwritable := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(unwritable, []byte("x"), 0o644); err != nil {
		t.Fatalf("failed to set up the test file: %v", err)
	}

	cfg := WithConfig(
		testUserID, "", "", "", false, slog.LevelError,
		WithRecordOutputDir(filepath.Join(unwritable, "child")),
	)
	eval, err := New(
		cfg,
		WithMetricStores(),
		WithScenario("integration", 1, func(ch chan<- definition.Event) {
			ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		}, testIdentity(), definition.KubeSchedulerSpec{}),
	)
	if err != nil {
		t.Fatalf("evaluator.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if code := eval.Run(ctx); code == 0 {
		t.Fatalf("evaluator.Run: expected a non-zero exit code when the record output dir is unwritable, got 0")
	}
}

// TestRun_RecordHeaderCarriesTheCallersKeyValuesAndTheEvaluatorsOwnVersion covers the
// first line of a really written record: the key-values, the input's identifier, the
// seed and the commit that the caller passes in are copied as given, and the version of
// the evaluator comes from the real build (in this repository's own test binary, the
// commit that git reports).
func TestRun_RecordHeaderCarriesTheCallersKeyValuesAndTheEvaluatorsOwnVersion(t *testing.T) {
	dir := t.TempDir()
	cfg := WithConfig(
		testUserID, "", "", "", false, slog.LevelError,
		WithRecordOutputDir(dir),
	)
	eval, err := New(
		cfg,
		WithMetricStores(),
		WithScenario("integration", 1, func(ch chan<- definition.Event) {
			ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
		}, testIdentity(), definition.KubeSchedulerSpec{}),
	)
	if err != nil {
		t.Fatalf("evaluator.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if code := eval.Run(ctx); code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}

	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("want exactly one record file in %s, got %v (err: %v)", dir, entries, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatalf("failed to read the record file: %v", err)
	}
	var header struct {
		Input struct {
			ID     string            `json:"id"`
			Seed   string            `json:"seed"`
			Params map[string]string `json:"params"`
		} `json:"input"`
		Execution struct {
			EvaluatorVersion string `json:"evaluator_version"`
			CallerCommit     string `json:"caller_commit"`
			Hardware         string `json:"hardware"`
		} `json:"execution"`
		Scheduler struct {
			Kind    string `json:"kind"`
			Profile string `json:"profile"`
		} `json:"scheduler"`
	}
	if err := json.Unmarshal([]byte(strings.SplitN(string(data), "\n", 2)[0]), &header); err != nil {
		t.Fatalf("the header line is not valid JSON: %v", err)
	}

	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatalf("git rev-parse HEAD: %v", err)
	}
	if got, want := header.Execution.EvaluatorVersion, strings.TrimSpace(string(head)); got != want {
		t.Errorf("execution.evaluator_version = %q, want the repository's HEAD %q", got, want)
	}
	if header.Input.ID != "input-v1" || header.Input.Seed != "seed-1" {
		t.Errorf("input.id, input.seed = %q, %q, want input-v1, seed-1", header.Input.ID, header.Input.Seed)
	}
	if got := header.Input.Params; len(got) != 2 || got["load"] != "1.1" || got["shrink"] != "0.05" {
		t.Errorf("input.params = %v, want load=1.1 and shrink=0.05", got)
	}
	if header.Execution.CallerCommit != "caller-commit-abc" {
		t.Errorf("execution.caller_commit = %q, want caller-commit-abc", header.Execution.CallerCommit)
	}
	if header.Execution.Hardware == "" {
		t.Errorf("execution.hardware is empty, want the machine's description")
	}
	if header.Scheduler.Kind != "kube-scheduler" || header.Scheduler.Profile != "LeastAllocated" {
		t.Errorf("scheduler = %+v, want kind kube-scheduler and profile LeastAllocated", header.Scheduler)
	}
}

// TestRun_WritesTheDeletionOfAServiceThatTheScenarioDeletes covers a Pod without an
// execution duration, deleted by the scenario: the really written record ends its
// instance with delete, not complete, and the run succeeds although no execution
// duration is given.
func TestRun_WritesTheDeletionOfAServiceThatTheScenarioDeletes(t *testing.T) {
	dir := t.TempDir()
	cfg := WithConfig(
		testUserID, "", "", "", false, slog.LevelError,
		WithRecordOutputDir(dir),
	)
	service := testServiceReplicaSet("service")
	eval, err := New(
		cfg,
		WithMetricStores(),
		WithScenario("integration", 1, func(ch chan<- definition.Event) {
			ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
			ch <- definition.NewEvent(definition.EventTypeCreate, service, 0)
			ch <- definition.NewEvent(definition.EventTypeDelete, service.DeepCopy(), 100*time.Second)
		}, testIdentity(), definition.KubeSchedulerSpec{}),
	)
	if err != nil {
		t.Fatalf("evaluator.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if code := eval.Run(ctx); code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}

	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("want exactly one record file in %s, got %v (err: %v)", dir, entries, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatalf("failed to read the record file: %v", err)
	}
	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("line %q is not valid JSON: %v", raw, err)
		}
		lines = append(lines, line)
	}
	if got := findTransitions(lines, "delete", ""); len(got) == 0 {
		t.Errorf("no delete record in the written file: %v", lines)
	}
	if got := findTransitions(lines, "complete", ""); len(got) != 0 {
		t.Errorf("complete records = %v, want none", got)
	}
}

func TestRun_RejectsAPodNoNodeCanHoldInTheWrittenRecord(t *testing.T) {
	dir := t.TempDir()
	cfg := WithConfig(
		testUserID, "", "", "", false, slog.LevelError,
		WithRecordOutputDir(dir),
	)
	eval, err := New(
		cfg,
		WithMetricStores(),
		WithScenario("integration", 1, func(ch chan<- definition.Event) {
			ch <- definition.NewEvent(definition.EventTypeCreate, testNode("4", "8Gi"), 0)
			ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("fits", "1", 0, time.Second), 0)
			ch <- definition.NewEvent(definition.EventTypeCreate, testReplicaSet("toobig", "8", 0, time.Hour), 0)
		}, testIdentity(), definition.KubeSchedulerSpec{},
			definition.WithUnschedulablePolicy(definition.RejectUnschedulable)),
	)
	if err != nil {
		t.Fatalf("evaluator.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if code := eval.Run(ctx); code != 0 {
		t.Fatalf("evaluator.Run: exit code %d", code)
	}

	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("want exactly one record file, got %v (err %v)", entries, err)
	}
	f, err := os.Open(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatalf("failed to open record file: %v", err)
	}
	defer f.Close()
	var lines []map[string]any
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var line map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			t.Fatalf("line %d is not valid JSON: %v", len(lines)+1, err)
		}
		lines = append(lines, line)
	}

	rejects := findTransitions(lines, "reject", "")
	if len(rejects) != 1 {
		t.Fatalf("got %d reject lines, want 1: %v", len(rejects), rejects)
	}
	if rejects[0]["state"] != "instance_status" || rejects[0]["before"] != "pending" || rejects[0]["after"] != "rejected" {
		t.Errorf("reject line = %v, want instance_status pending -> rejected", rejects[0])
	}
	if got := len(findTransitions(lines, "complete", "")); got != 1 {
		t.Errorf("got %d complete lines, want 1 (the Pod that fit)", got)
	}
}
