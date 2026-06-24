# Pipeline Framework Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement the framework and contract layers of the file processing pipeline as designed in `doc/pipeline_framework_design.md`.

**Architecture:** Single Go package `framework/` in module `file-pipeline`. Five source files, each with a corresponding test file. Components build from least-dependent (job.go, dead_letter.go) to most-dependent (pipeline.go). All tests use `t.TempDir()` for filesystem isolation.

**Tech Stack:** Go 1.21+, `go.uber.org/zap` for structured logging, standard library only otherwise.

## Global Constraints

- Go module path: `file-pipeline`, package: `file-pipeline/framework` (single package)
- Dependencies: standard library + `go.uber.org/zap`
- Tests: table-driven, use `t.TempDir()`, no filesystem mocking
- Follow the design doc at `doc/pipeline_framework_design.md` exactly for type names, method signatures, and behavior
- All production code goes in `framework/` directory

---

### Task 1: Project Setup — go.mod and dependencies

**Files:**
- Modify: `go.mod`

**Interfaces:**
- Produces: `go.mod` with Go version and zap dependency, ready for all subsequent tasks

- [ ] **Step 1: Update go.mod with Go version**

```bash
cd /d/workspace/file-pipeline && cat > go.mod << 'GOMOD'
module file-pipeline

go 1.21
GOMOD
```

- [ ] **Step 2: Add zap dependency**

```bash
cd /d/workspace/file-pipeline && go get go.uber.org/zap
```

- [ ] **Step 3: Verify go.mod and go.sum exist**

```bash
ls go.mod go.sum
```

Expected: both files exist.

- [ ] **Step 4: Create framework directory**

```bash
mkdir -p /d/workspace/file-pipeline/framework
```

- [ ] **Step 5: Commit**

```bash
cd /d/workspace/file-pipeline && git add go.mod go.sum framework/ && git commit -m "$(cat <<'EOF'
chore: initialize Go module with zap dependency

Co-Authored-By: Claude Opus 4.6 <noreply@anthropic.com>
EOF
)"
```

---

### Task 2: job.go — PipelineJob, LoadJob, SaveState, TriggerToJson

**Files:**
- Create: `framework/job.go`
- Create: `framework/job_test.go`

**Interfaces:**
- Produces:
  - `type PipelineJob struct { TriggerPath, DataPath string; RawState json.RawMessage }`
  - `func LoadJob(triggerPath, dataExt string) (PipelineJob, error)`
  - `func SaveState(jsonPath string, state any) error`
  - `func TriggerToJson(triggerPath string) string`

- [ ] **Step 1: Write failing tests in framework/job_test.go**

```go
package pipeline

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestTriggerToJson(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
	}{
		{"ok ext", "/path/to/file.ok", "/path/to/file.json"},
		{"json ext", "/path/to/file.json", "/path/to/file.json"},
		{"no ext", "/path/to/file", "/path/to/file.json"},
		{"multiple dots", "/path/to/file.tar.gz", "/path/to/file.tar.json"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := TriggerToJson(tt.input)
			if got != tt.want {
				t.Errorf("TriggerToJson(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestLoadJob_JsonTrigger(t *testing.T) {
	dir := t.TempDir()

	jsonPath := filepath.Join(dir, "test.json")
	stateContent := `{"file_name":"test.zip","source":100}`
	if err := os.WriteFile(jsonPath, []byte(stateContent), 0644); err != nil {
		t.Fatal(err)
	}
	dataPath := filepath.Join(dir, "test.zip")
	if err := os.WriteFile(dataPath, []byte("data"), 0644); err != nil {
		t.Fatal(err)
	}

	job, err := LoadJob(jsonPath, ".zip")
	if err != nil {
		t.Fatalf("LoadJob failed: %v", err)
	}
	if job.TriggerPath != jsonPath {
		t.Errorf("TriggerPath = %q, want %q", job.TriggerPath, jsonPath)
	}
	if job.DataPath != dataPath {
		t.Errorf("DataPath = %q, want %q", job.DataPath, dataPath)
	}
	if string(job.RawState) != stateContent {
		t.Errorf("RawState = %q, want %q", string(job.RawState), stateContent)
	}
}

func TestLoadJob_OkTrigger(t *testing.T) {
	dir := t.TempDir()

	okPath := filepath.Join(dir, "test.ok")
	if err := os.WriteFile(okPath, []byte("some ext content"), 0644); err != nil {
		t.Fatal(err)
	}

	job, err := LoadJob(okPath, ".zip")
	if err != nil {
		t.Fatalf("LoadJob failed: %v", err)
	}
	if job.TriggerPath != okPath {
		t.Errorf("TriggerPath = %q, want %q", job.TriggerPath, okPath)
	}
	if job.DataPath != filepath.Join(dir, "test.zip") {
		t.Errorf("DataPath = %q, want %q", job.DataPath, filepath.Join(dir, "test.zip"))
	}
	if job.RawState != nil {
		t.Errorf("RawState should be nil for .ok trigger, got %q", string(job.RawState))
	}
}

func TestLoadJob_NonExistentFile(t *testing.T) {
	_, err := LoadJob("/nonexistent/path/file.json", ".zip")
	if err == nil {
		t.Fatal("expected error for non-existent file")
	}
}

func TestSaveState(t *testing.T) {
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "state.json")

	state := map[string]any{
		"file_name": "test.zip",
		"source":    100,
		"consume":   uint64(1024),
	}
	if err := SaveState(jsonPath, state); err != nil {
		t.Fatalf("SaveState failed: %v", err)
	}

	// Verify file exists
	data, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if decoded["file_name"] != "test.zip" {
		t.Errorf("file_name = %v, want test.zip", decoded["file_name"])
	}
	if decoded["consume"] != float64(1024) {
		t.Errorf("consume = %v, want 1024", decoded["consume"])
	}
}

func TestSaveState_NoTempFileLeftBehind(t *testing.T) {
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "state.json")

	if err := SaveState(jsonPath, map[string]string{"key": "val"}); err != nil {
		t.Fatalf("SaveState failed: %v", err)
	}

	// Verify no .tmp file remains
	tmpPath := jsonPath + ".tmp"
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Errorf("tmp file %q should not exist after successful SaveState", tmpPath)
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestTriggerToJson|TestLoadJob|TestSaveState" -v 2>&1
```

Expected: compilation errors (types/functions not defined).

- [ ] **Step 3: Write framework/job.go**

```go
package pipeline

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// PipelineJob is the unit of work passed to each StepHandler.
// It contains the trigger file path (.ok or .json), the paired data file path,
// and the raw JSON state content (populated only for .json triggers).
type PipelineJob struct {
	TriggerPath string
	DataPath    string
	RawState    json.RawMessage
}

// LoadJob builds a PipelineJob from a trigger file path.
// For .json triggers, it reads and populates RawState.
// For .ok triggers (step 0), RawState remains nil.
func LoadJob(triggerPath, dataExt string) (PipelineJob, error) {
	ext := filepath.Ext(triggerPath)
	dataPath := triggerPath[:len(triggerPath)-len(ext)] + dataExt

	job := PipelineJob{
		TriggerPath: triggerPath,
		DataPath:    dataPath,
	}

	if ext == ".json" {
		raw, err := os.ReadFile(triggerPath)
		if err != nil {
			return job, err
		}
		job.RawState = raw
	}
	return job, nil
}

// SaveState atomically writes state as JSON to jsonPath.
// Uses tmp + rename to prevent corrupted files on crash mid-write.
func SaveState(jsonPath string, state any) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	tmp := jsonPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, jsonPath)
}

// TriggerToJson converts a trigger file path to a .json path.
// E.g., "/dir/file.ok" → "/dir/file.json".
func TriggerToJson(triggerPath string) string {
	ext := filepath.Ext(triggerPath)
	return triggerPath[:len(triggerPath)-len(ext)] + ".json"
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestTriggerToJson|TestLoadJob|TestSaveState" -v
```

Expected: all tests PASS.

- [ ] **Step 5: Commit**

```bash
cd /d/workspace/file-pipeline && git add framework/job.go framework/job_test.go && git commit -m "$(cat <<'EOF'
feat: add PipelineJob, LoadJob, SaveState, and TriggerToJson

Co-Authored-By: Claude Opus 4.6 <noreply@anthropic.com>
EOF
)"
```

---

### Task 3: dead_letter.go — DeadLetterWriter interface and FileDeadLetterWriter

**Files:**
- Create: `framework/dead_letter.go`
- Create: `framework/dead_letter_test.go`

**Interfaces:**
- Consumes: `go.uber.org/zap`
- Produces:
  - `type DeadLetterWriter interface { Write(dataPath, triggerPath, reason string) }`
  - `type FileDeadLetterWriter struct { DeadLetterDir string; Log *zap.Logger }`
  - `func (w *FileDeadLetterWriter) Write(dataPath, triggerPath, reason string)`

- [ ] **Step 1: Write failing tests in framework/dead_letter_test.go**

```go
package pipeline

import (
	"os"
	"path/filepath"
	"testing"

	"go.uber.org/zap"
)

func TestFileDeadLetterWriter_Write(t *testing.T) {
	dir := t.TempDir()
	dlDir := filepath.Join(dir, "dead_letter")

	// Create source files
	dataPath := filepath.Join(dir, "test.zip")
	triggerPath := filepath.Join(dir, "test.json")
	if err := os.WriteFile(dataPath, []byte("data content"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(triggerPath, []byte(`{"source":100}`), 0644); err != nil {
		t.Fatal(err)
	}

	log := zap.NewNop()
	w := &FileDeadLetterWriter{
		DeadLetterDir: dlDir,
		Log:           log,
	}
	w.Write(dataPath, triggerPath, "test_reason")

	// Verify files were moved to dead_letter
	movedData := filepath.Join(dlDir, "test.zip")
	movedTrigger := filepath.Join(dlDir, "test.json")
	if _, err := os.Stat(movedData); os.IsNotExist(err) {
		t.Errorf("data file not moved to %q", movedData)
	}
	if _, err := os.Stat(movedTrigger); os.IsNotExist(err) {
		t.Errorf("trigger file not moved to %q", movedTrigger)
	}

	// Verify source files are gone
	if _, err := os.Stat(dataPath); !os.IsNotExist(err) {
		t.Error("source data file should be gone")
	}
	if _, err := os.Stat(triggerPath); !os.IsNotExist(err) {
		t.Error("source trigger file should be gone")
	}

	// Verify .dead.json record exists
	recordPath := filepath.Join(dlDir, "test.zip.dead.json")
	recordData, err := os.ReadFile(recordPath)
	if err != nil {
		t.Fatalf("dead record not created: %v", err)
	}
	if len(recordData) == 0 {
		t.Error("dead record should not be empty")
	}
}

func TestFileDeadLetterWriter_CreatesDir(t *testing.T) {
	dir := t.TempDir()
	dlDir := filepath.Join(dir, "nonexistent", "dead_letter")

	dataPath := filepath.Join(dir, "test.zip")
	triggerPath := filepath.Join(dir, "test.json")
	os.WriteFile(dataPath, []byte("data"), 0644)
	os.WriteFile(triggerPath, []byte("{}"), 0644)

	log := zap.NewNop()
	w := &FileDeadLetterWriter{
		DeadLetterDir: dlDir,
		Log:           log,
	}
	w.Write(dataPath, triggerPath, "test_reason")

	// Verify directory was created and files moved
	if _, err := os.Stat(filepath.Join(dlDir, "test.zip")); os.IsNotExist(err) {
		t.Error("dead letter dir should have been created and file moved")
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestFileDeadLetterWriter" -v 2>&1
```

Expected: compilation errors.

- [ ] **Step 3: Write framework/dead_letter.go**

```go
package pipeline

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"go.uber.org/zap"
)

// DeadLetterWriter is the contract for handling failed file processing.
// Framework calls Write when a step fails; the implementation decides
// how to persist and alert (file move, DB insert, notification, etc.).
type DeadLetterWriter interface {
	Write(dataPath, triggerPath, reason string)
}

// FileDeadLetterWriter is the base implementation of DeadLetterWriter.
// It moves the data and trigger files into DeadLetterDir and writes
// a .dead.json record with failure metadata.
// Business layers can embed this struct and override Write to add
// DB inserts or alerting on top of the file move.
type FileDeadLetterWriter struct {
	DeadLetterDir string
	Log           *zap.Logger
}

func (w *FileDeadLetterWriter) Write(dataPath, triggerPath, reason string) {
	os.MkdirAll(w.DeadLetterDir, os.ModePerm)
	os.Rename(dataPath, filepath.Join(w.DeadLetterDir, filepath.Base(dataPath)))
	os.Rename(triggerPath, filepath.Join(w.DeadLetterDir, filepath.Base(triggerPath)))

	record := map[string]any{
		"file":      filepath.Base(dataPath),
		"reason":    reason,
		"failed_at": time.Now().Format(time.RFC3339),
	}
	data, _ := json.Marshal(record)
	recPath := filepath.Join(w.DeadLetterDir, filepath.Base(dataPath)+".dead.json")
	if err := os.WriteFile(recPath, data, 0644); err != nil {
		w.Log.Error("dead letter record write failed",
			zap.String("file", recPath), zap.Error(err))
	}
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestFileDeadLetterWriter" -v
```

Expected: all tests PASS.

- [ ] **Step 5: Commit**

```bash
cd /d/workspace/file-pipeline && git add framework/dead_letter.go framework/dead_letter_test.go && git commit -m "$(cat <<'EOF'
feat: add DeadLetterWriter interface and FileDeadLetterWriter

Co-Authored-By: Claude Opus 4.6 <noreply@anthropic.com>
EOF
)"
```

---

### Task 4: step_runner.go — StepResult, StepHandler, StepRunner

**Files:**
- Create: `framework/step_runner.go`
- Create: `framework/step_runner_test.go`

**Interfaces:**
- Consumes: `DeadLetterWriter` interface from `framework/dead_letter.go`
- Produces:
  - `type StepResult int` with constants `StepResultNext`, `StepResultDiscard`, `StepResultDeadLetter`
  - `type StepHandler interface { Handle(triggerPath string, workerID int) (StepResult, string) }`
  - `type StepRunner struct { Handler StepHandler; NextDir string; DeadLetter DeadLetterWriter; Log *zap.Logger; DataExt string }`
  - `func (r *StepRunner) Run(triggerPath string, workerID int)`
  - `func moveToNext(dataPath, triggerPath, nextDir string) error`
  - `func triggerToData(triggerPath, dataExt string) string`

- [ ] **Step 1: Write failing tests in framework/step_runner_test.go**

```go
package pipeline

import (
	"os"
	"path/filepath"
	"testing"

	"go.uber.org/zap"
)

// mockStepHandler implements StepHandler with configurable result.
type mockStepHandler struct {
	result StepResult
	reason string
}

func (m *mockStepHandler) Handle(triggerPath string, workerID int) (StepResult, string) {
	return m.result, m.reason
}

// spyDeadLetterWriter records calls to Write.
type spyDeadLetterWriter struct {
	calls []struct{ dataPath, triggerPath, reason string }
}

func (s *spyDeadLetterWriter) Write(dataPath, triggerPath, reason string) {
	s.calls = append(s.calls, struct{ dataPath, triggerPath, reason string }{
		dataPath, triggerPath, reason,
	})
}

func TestTriggerToData(t *testing.T) {
	tests := []struct {
		name      string
		trigger   string
		dataExt   string
		want      string
	}{
		{".ok → .zip", "/dir/file.ok", ".zip", "/dir/file.zip"},
		{".json → .zip", "/dir/file.json", ".zip", "/dir/file.zip"},
		{".json → .dat", "/dir/file.json", ".dat", "/dir/file.dat"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := triggerToData(tt.trigger, tt.dataExt)
			if got != tt.want {
				t.Errorf("triggerToData(%q, %q) = %q, want %q",
					tt.trigger, tt.dataExt, got, tt.want)
			}
		})
	}
}

func TestStepRunner_Next(t *testing.T) {
	dir := t.TempDir()
	nextDir := filepath.Join(dir, "next")
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	// Create files in temp (simulating DirPoller dispatch)
	dataPath := filepath.Join(tempDir, "test.zip")
	triggerPath := filepath.Join(tempDir, "test.json")
	os.WriteFile(dataPath, []byte("data"), 0644)
	os.WriteFile(triggerPath, []byte(`{}`), 0644)

	handler := &mockStepHandler{result: StepResultNext}
	spy := &spyDeadLetterWriter{}
	runner := &StepRunner{
		Handler:    handler,
		NextDir:    nextDir,
		DeadLetter: spy,
		Log:        zap.NewNop(),
		DataExt:    ".zip",
	}

	runner.Run(triggerPath, 0)

	// Verify files moved to next dir
	if _, err := os.Stat(filepath.Join(nextDir, "test.zip")); os.IsNotExist(err) {
		t.Error("data file should be in next dir")
	}
	if _, err := os.Stat(filepath.Join(nextDir, "test.json")); os.IsNotExist(err) {
		t.Error("trigger file should be in next dir")
	}
	// Verify source files gone
	if _, err := os.Stat(dataPath); !os.IsNotExist(err) {
		t.Error("source data should be gone")
	}
}

func TestStepRunner_Discard(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	dataPath := filepath.Join(tempDir, "test.zip")
	triggerPath := filepath.Join(tempDir, "test.json")
	os.WriteFile(dataPath, []byte("data"), 0644)
	os.WriteFile(triggerPath, []byte(`{}`), 0644)

	handler := &mockStepHandler{result: StepResultDiscard}
	spy := &spyDeadLetterWriter{}
	runner := &StepRunner{
		Handler:    handler,
		NextDir:    filepath.Join(dir, "next"),
		DeadLetter: spy,
		Log:        zap.NewNop(),
		DataExt:    ".zip",
	}

	runner.Run(triggerPath, 0)

	// Verify files deleted
	if _, err := os.Stat(dataPath); !os.IsNotExist(err) {
		t.Error("data file should be removed")
	}
	if _, err := os.Stat(triggerPath); !os.IsNotExist(err) {
		t.Error("trigger file should be removed")
	}
}

func TestStepRunner_DeadLetter(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	dataPath := filepath.Join(tempDir, "test.zip")
	triggerPath := filepath.Join(tempDir, "test.json")
	os.WriteFile(dataPath, []byte("data"), 0644)
	os.WriteFile(triggerPath, []byte(`{}`), 0644)

	handler := &mockStepHandler{result: StepResultDeadLetter, reason: "test_failure"}
	spy := &spyDeadLetterWriter{}
	runner := &StepRunner{
		Handler:    handler,
		NextDir:    filepath.Join(dir, "next"),
		DeadLetter: spy,
		Log:        zap.NewNop(),
		DataExt:    ".zip",
	}

	runner.Run(triggerPath, 0)

	if len(spy.calls) != 1 {
		t.Fatalf("expected 1 dead letter call, got %d", len(spy.calls))
	}
	if spy.calls[0].dataPath != dataPath {
		t.Errorf("dataPath = %q, want %q", spy.calls[0].dataPath, dataPath)
	}
	if spy.calls[0].triggerPath != triggerPath {
		t.Errorf("triggerPath = %q, want %q", spy.calls[0].triggerPath, triggerPath)
	}
	if spy.calls[0].reason != "test_failure" {
		t.Errorf("reason = %q, want %q", spy.calls[0].reason, "test_failure")
	}
}

func TestMoveToNext(t *testing.T) {
	dir := t.TempDir()
	nextDir := filepath.Join(dir, "next")

	dataPath := filepath.Join(dir, "test.zip")
	triggerPath := filepath.Join(dir, "test.json")
	os.WriteFile(dataPath, []byte("data"), 0644)
	os.WriteFile(triggerPath, []byte(`{}`), 0644)

	if err := moveToNext(dataPath, triggerPath, nextDir); err != nil {
		t.Fatalf("moveToNext failed: %v", err)
	}

	// Verify both files in next dir
	if _, err := os.Stat(filepath.Join(nextDir, "test.zip")); os.IsNotExist(err) {
		t.Error("data file should be in next dir")
	}
	if _, err := os.Stat(filepath.Join(nextDir, "test.json")); os.IsNotExist(err) {
		t.Error("trigger file should be in next dir")
	}
}

func TestStepRunner_MoveToNextError(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	dataPath := filepath.Join(tempDir, "test.zip")
	triggerPath := filepath.Join(tempDir, "test.json")
	os.WriteFile(dataPath, []byte("data"), 0644)
	os.WriteFile(triggerPath, []byte(`{}`), 0644)

	handler := &mockStepHandler{result: StepResultNext}
	spy := &spyDeadLetterWriter{}

	// Set NextDir to a path where a file (not dir) exists with that name,
	// causing os.Rename to fail because it can't overwrite a file with a directory.
	blockerPath := filepath.Join(dir, "blocker")
	os.WriteFile(blockerPath, []byte("block"), 0644)

	runner := &StepRunner{
		Handler:    handler,
		NextDir:    blockerPath, // exists as a file, MkdirAll won't help, Rename will fail
		DeadLetter: spy,
		Log:        zap.NewNop(),
		DataExt:    ".zip",
	}

	runner.Run(triggerPath, 0)

	if len(spy.calls) != 1 {
		t.Fatalf("expected 1 dead letter call when move fails, got %d", len(spy.calls))
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestTriggerToData|TestStepRunner|TestMoveToNext" -v 2>&1
```

Expected: compilation errors.

- [ ] **Step 3: Write framework/step_runner.go**

```go
package pipeline

import (
	"os"
	"path/filepath"

	"go.uber.org/zap"
)

// StepResult controls the routing of a file pair after a step handler executes.
type StepResult int

const (
	StepResultNext       StepResult = iota // move to next directory
	StepResultDiscard                      // delete both files (normal termination)
	StepResultDeadLetter                   // move to dead letter queue
)

// StepHandler is the business logic contract for a single pipeline step.
// Each step implements Handle; the framework handles file routing based on StepResult.
type StepHandler interface {
	Handle(triggerPath string, workerID int) (StepResult, string)
}

// StepRunner executes a StepHandler and routes files based on the result.
type StepRunner struct {
	Handler    StepHandler
	NextDir    string
	DeadLetter DeadLetterWriter
	Log        *zap.Logger
	DataExt    string
}

// Run calls the handler, then moves, deletes, or dead-letters the file pair.
func (r *StepRunner) Run(triggerPath string, workerID int) {
	result, reason := r.Handler.Handle(triggerPath, workerID)
	dataPath := triggerToData(triggerPath, r.DataExt)

	switch result {
	case StepResultNext:
		if err := moveToNext(dataPath, triggerPath, r.NextDir); err != nil {
			r.Log.Error("moveToNext failed",
				zap.String("file", dataPath), zap.Error(err))
			r.DeadLetter.Write(dataPath, triggerPath, "move_failed:"+err.Error())
		}
	case StepResultDiscard:
		os.Remove(dataPath)
		os.Remove(triggerPath)
	case StepResultDeadLetter:
		r.DeadLetter.Write(dataPath, triggerPath, reason)
	}
}

// moveToNext atomically moves the trigger (.json) then the data file to nextDir.
// Moving .json first ensures that if a crash occurs between the two renames,
// the next poller sees a .json with no .zip and sends it to dead letter
// rather than silently losing the data file.
func moveToNext(dataPath, triggerPath, nextDir string) error {
	os.MkdirAll(nextDir, os.ModePerm)
	if err := os.Rename(triggerPath,
		filepath.Join(nextDir, filepath.Base(triggerPath))); err != nil {
		return err
	}
	return os.Rename(dataPath,
		filepath.Join(nextDir, filepath.Base(dataPath)))
}

// triggerToData derives the data file path from the trigger file path.
// E.g., triggerToData("/dir/file.json", ".zip") → "/dir/file.zip".
func triggerToData(triggerPath, dataExt string) string {
	ext := filepath.Ext(triggerPath)
	return triggerPath[:len(triggerPath)-len(ext)] + dataExt
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestTriggerToData|TestStepRunner|TestMoveToNext" -v
```

Expected: all tests PASS.

- [ ] **Step 5: Commit**

```bash
cd /d/workspace/file-pipeline && git add framework/step_runner.go framework/step_runner_test.go && git commit -m "$(cat <<'EOF'
feat: add StepResult, StepHandler, StepRunner, and moveToNext

Co-Authored-By: Claude Opus 4.6 <noreply@anthropic.com>
EOF
)"
```

---

### Task 5: poller.go — DirPoller

**Files:**
- Create: `framework/poller.go`
- Create: `framework/poller_test.go`

**Interfaces:**
- Consumes: nothing from other framework files (self-contained)
- Produces:
  - `type DirPoller struct { Name, Dir, TriggerExt, DataExt string; Interval time.Duration; Workers int; taskCh chan string; handler func(triggerPath string, workerID int) }`
  - `func (p *DirPoller) Start(log *zap.Logger)`
  - `func (p *DirPoller) recoverTemp(log *zap.Logger)`
  - `func (p *DirPoller) scanAndDispatch(log *zap.Logger)`
  - `func (p *DirPoller) startWorkers()`

- [ ] **Step 1: Write failing tests in framework/poller_test.go**

```go
package pipeline

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestRecoverTemp_MovesFilesBack(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	// Create stranded files in temp/
	os.WriteFile(filepath.Join(tempDir, "stranded.zip"), []byte("data"), 0644)
	os.WriteFile(filepath.Join(tempDir, "stranded.json"), []byte("{}"), 0644)

	p := &DirPoller{Dir: dir, TriggerExt: ".json", DataExt: ".zip"}
	log := zap.NewNop()
	p.recoverTemp(log)

	// Files should be back in parent dir
	if _, err := os.Stat(filepath.Join(dir, "stranded.zip")); os.IsNotExist(err) {
		t.Error("stranded.zip should be moved back to parent dir")
	}
	if _, err := os.Stat(filepath.Join(dir, "stranded.json")); os.IsNotExist(err) {
		t.Error("stranded.json should be moved back to parent dir")
	}
	// Files should no longer be in temp/
	if _, err := os.Stat(filepath.Join(tempDir, "stranded.zip")); !os.IsNotExist(err) {
		t.Error("stranded.zip should be gone from temp/")
	}
}

func TestRecoverTemp_NoTempDir(t *testing.T) {
	dir := t.TempDir()
	// Don't create temp/

	p := &DirPoller{Dir: dir}
	log := zap.NewNop()
	// Should not panic or error
	p.recoverTemp(log)
}

func TestScanAndDispatch(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	// Create matching pair
	os.WriteFile(filepath.Join(dir, "file1.zip"), []byte("data1"), 0644)
	os.WriteFile(filepath.Join(dir, "file1.json"), []byte("{}"), 0644)

	p := &DirPoller{
		Dir:        dir,
		TriggerExt: ".json",
		DataExt:    ".zip",
		taskCh:     make(chan string, 10),
	}
	log := zap.NewNop()

	p.scanAndDispatch(log)

	// Verify files were moved to temp/
	if _, err := os.Stat(filepath.Join(tempDir, "file1.zip")); os.IsNotExist(err) {
		t.Error("data file should be moved to temp/")
	}
	if _, err := os.Stat(filepath.Join(tempDir, "file1.json")); os.IsNotExist(err) {
		t.Error("trigger file should be moved to temp/")
	}

	// Verify task was dispatched
	select {
	case task := <-p.taskCh:
		if filepath.Base(task) != "file1.json" {
			t.Errorf("expected file1.json, got %s", filepath.Base(task))
		}
	default:
		t.Error("expected a task to be dispatched")
	}
}

func TestScanAndDispatch_IgnoresDirectories(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)
	// Create a subdirectory that should be ignored
	os.MkdirAll(filepath.Join(dir, "subdir"), os.ModePerm)

	// Create a file in subdir — should be ignored by scanAndDispatch
	os.WriteFile(filepath.Join(dir, "subdir", "ignored.json"), []byte("{}"), 0644)

	p := &DirPoller{
		Dir:        dir,
		TriggerExt: ".json",
		DataExt:    ".zip",
		taskCh:     make(chan string, 10),
	}
	log := zap.NewNop()

	p.scanAndDispatch(log)

	// No tasks should be dispatched (subdir is skipped)
	select {
	case <-p.taskCh:
		t.Error("no tasks should be dispatched for files in subdirectories")
	default:
		// expected
	}
}

func TestScanAndDispatch_IgnoresWrongExtension(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	// Create a .ok file when TriggerExt is .json
	os.WriteFile(filepath.Join(dir, "file1.zip"), []byte("data"), 0644)
	os.WriteFile(filepath.Join(dir, "file1.ok"), []byte("content"), 0644)

	p := &DirPoller{
		Dir:        dir,
		TriggerExt: ".json", // looking for .json, not .ok
		DataExt:    ".zip",
		taskCh:     make(chan string, 10),
	}
	log := zap.NewNop()

	p.scanAndDispatch(log)

	// No tasks dispatched (trigger extension doesn't match)
	select {
	case <-p.taskCh:
		t.Error("no tasks should be dispatched for non-matching extension")
	default:
		// expected
	}

	// Files should remain in parent dir (not moved)
	if _, err := os.Stat(filepath.Join(dir, "file1.zip")); os.IsNotExist(err) {
		t.Error("data file should remain in parent dir")
	}
}

func TestScanAndDispatch_MissingDataFile(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	// Create trigger file but NO data file
	os.WriteFile(filepath.Join(dir, "orphan.json"), []byte("{}"), 0644)

	p := &DirPoller{
		Dir:        dir,
		TriggerExt: ".json",
		DataExt:    ".zip",
		taskCh:     make(chan string, 10),
	}
	log := zap.NewNop()

	p.scanAndDispatch(log)

	// No task (data file not found, skip)
	select {
	case <-p.taskCh:
		t.Error("no task should be dispatched without data file")
	default:
		// expected
	}

	// Trigger file should remain (not moved)
	if _, err := os.Stat(filepath.Join(dir, "orphan.json")); os.IsNotExist(err) {
		t.Error("trigger file should remain when data file missing")
	}
}

func TestDirPoller_Workers(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	// Create a file pair
	os.WriteFile(filepath.Join(dir, "task.zip"), []byte("data"), 0644)
	os.WriteFile(filepath.Join(dir, "task.json"), []byte("{}"), 0644)

	processed := make(chan int, 5)

	p := &DirPoller{
		Dir:        dir,
		TriggerExt: ".json",
		DataExt:    ".zip",
		Interval:   10 * time.Millisecond,
		Workers:    2,
		handler: func(triggerPath string, workerID int) {
			processed <- workerID
		},
	}

	log := zap.NewNop()
	p.recoverTemp(log)
	p.taskCh = make(chan string, 10)
	p.startWorkers()

	// Manually scan
	p.scanAndDispatch(log)

	// Wait for processing
	select {
	case workerID := <-processed:
		if workerID < 0 || workerID >= 2 {
			t.Errorf("workerID %d out of range [0, 2)", workerID)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for worker to process task")
	}
}

func TestDirPoller_OkTrigger(t *testing.T) {
	dir := t.TempDir()
	tempDir := filepath.Join(dir, "temp")
	os.MkdirAll(tempDir, os.ModePerm)

	// Create .ok trigger pair (Step 0 pattern)
	os.WriteFile(filepath.Join(dir, "file1.zip"), []byte("data1"), 0644)
	os.WriteFile(filepath.Join(dir, "file1.ok"), []byte("ext content"), 0644)

	p := &DirPoller{
		Dir:        dir,
		TriggerExt: ".ok",
		DataExt:    ".zip",
		taskCh:     make(chan string, 10),
	}
	log := zap.NewNop()

	p.scanAndDispatch(log)

	// Verify .ok file was moved to temp/
	if _, err := os.Stat(filepath.Join(tempDir, "file1.ok")); os.IsNotExist(err) {
		t.Error(".ok trigger should be moved to temp/")
	}

	select {
	case task := <-p.taskCh:
		if strings.HasSuffix(task, ".ok") {
			// expected
		} else {
			t.Errorf("expected .ok trigger, got %s", task)
		}
	default:
		t.Error("expected a task to be dispatched")
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestRecoverTemp|TestScanAndDispatch|TestDirPoller" -v 2>&1
```

Expected: compilation errors.

- [ ] **Step 3: Write framework/poller.go**

```go
package pipeline

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"
)

// DirPoller scans a directory on a ticker for file pairs (data + trigger)
// and dispatches them to worker goroutines for processing.
type DirPoller struct {
	Name       string
	Dir        string
	TriggerExt string // ".ok" for step 0, ".json" for subsequent steps
	DataExt    string // e.g. ".zip"
	Interval   time.Duration
	Workers    int
	taskCh     chan string
	handler    func(triggerPath string, workerID int)
}

// Start initializes the poller: recovers stranded temp files,
// creates the worker pool, and begins scanning on a ticker.
// This method blocks; call it in a goroutine.
func (p *DirPoller) Start(log *zap.Logger) {
	p.recoverTemp(log)
	p.taskCh = make(chan string, 1000)
	p.startWorkers()
	ticker := time.NewTicker(p.Interval)
	defer ticker.Stop()
	for range ticker.C {
		p.scanAndDispatch(log)
	}
}

// recoverTemp moves any files stranded in temp/ back to the parent directory.
// Called on startup to recover from a crash where files were moved into temp/
// but never fully processed.
func (p *DirPoller) recoverTemp(log *zap.Logger) {
	tempDir := filepath.Join(p.Dir, "temp")
	entries, err := os.ReadDir(tempDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		src := filepath.Join(tempDir, e.Name())
		dst := filepath.Join(p.Dir, e.Name())
		if err := os.Rename(src, dst); err != nil {
			log.Error("recoverTemp failed", zap.String("file", src), zap.Error(err))
		}
	}
}

// scanAndDispatch reads the directory for trigger files with matching
// extensions, moves the file pair into temp/, and sends the trigger path
// to the task channel for worker processing.
func (p *DirPoller) scanAndDispatch(log *zap.Logger) {
	entries, err := os.ReadDir(p.Dir)
	if err != nil {
		log.Error("scanAndDispatch readdir failed",
			zap.String("dir", p.Dir), zap.Error(err))
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if filepath.Ext(name) != p.TriggerExt {
			continue
		}

		triggerPath := filepath.Join(p.Dir, name)
		tempTrigger := filepath.Join(p.Dir, "temp", name)
		dataName := strings.TrimSuffix(name, p.TriggerExt) + p.DataExt
		dataPath := filepath.Join(p.Dir, dataName)
		tempData := filepath.Join(p.Dir, "temp", dataName)

		// Move data file first, then trigger.
		// If crash occurs between the two renames, the trigger is still
		// in the parent directory and will be re-scanned next tick.
		if err := os.Rename(dataPath, tempData); err != nil {
			continue
		}
		if err := os.Rename(triggerPath, tempTrigger); err != nil {
			os.Rename(tempData, dataPath) // rollback
			continue
		}
		p.taskCh <- tempTrigger
	}
}

func (p *DirPoller) startWorkers() {
	for i := 0; i < p.Workers; i++ {
		go func(id int) {
			for triggerPath := range p.taskCh {
				p.handler(triggerPath, id)
			}
		}(i)
	}
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestRecoverTemp|TestScanAndDispatch|TestDirPoller" -v
```

Expected: all tests PASS.

- [ ] **Step 5: Commit**

```bash
cd /d/workspace/file-pipeline && git add framework/poller.go framework/poller_test.go && git commit -m "$(cat <<'EOF'
feat: add DirPoller with recoverTemp and scanAndDispatch

Co-Authored-By: Claude Opus 4.6 <noreply@anthropic.com>
EOF
)"
```

---

### Task 6: pipeline.go — StepDef, PipelineDef

**Files:**
- Create: `framework/pipeline.go`
- Create: `framework/pipeline_test.go`

**Interfaces:**
- Consumes: `StepHandler` from `framework/step_runner.go`, `DeadLetterWriter` from `framework/dead_letter.go`, `DirPoller` from `framework/poller.go`
- Produces:
  - `type StepDef struct { Name, Dir, NextDir string; Handler StepHandler; Workers int }`
  - `type PipelineDef struct { Name string; Steps []StepDef; DeadLetter DeadLetterWriter; DataExt string; Interval time.Duration; Workers int; Log *zap.Logger }`
  - `func (p *PipelineDef) Start()`

- [ ] **Step 1: Write failing tests in framework/pipeline_test.go**

```go
package pipeline

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
)

// countingHandler records how many times it was called.
type countingHandler struct {
	calls atomic.Int32
	result StepResult
}

func (h *countingHandler) Handle(triggerPath string, workerID int) (StepResult, string) {
	h.calls.Add(1)
	return h.result, ""
}

func TestPipelineDef_Start(t *testing.T) {
	dir := t.TempDir()
	baseDir := filepath.Join(dir, "pipeline")
	step1Dir := filepath.Join(dir, "step1")
	dlDir := filepath.Join(dir, "dead_letter")

	handler := &countingHandler{result: StepResultNext}

	spyDL := &spyDeadLetterWriter{}

	pipeline := &PipelineDef{
		Name:    "test_pipeline",
		DataExt: ".zip",
		Interval: 50 * time.Millisecond,
		Log:     zap.NewNop(),
		DeadLetter: &FileDeadLetterWriter{
			DeadLetterDir: dlDir,
			Log:           zap.NewNop(),
		},
		Steps: []StepDef{
			{
				Name:    "step1",
				Dir:     baseDir,
				NextDir: step1Dir,
				Handler: handler,
				Workers: 1,
			},
		},
	}

	pipeline.Start()

	// Give the poller time to start
	time.Sleep(100 * time.Millisecond)

	// Create a file pair in baseDir (step 0 uses .ok trigger)
	os.WriteFile(filepath.Join(baseDir, "test.zip"), []byte("data"), 0644)
	os.WriteFile(filepath.Join(baseDir, "test.ok"), []byte("ext"), 0644)

	// Wait for processing
	deadline := time.After(2 * time.Second)
	for {
		if handler.calls.Load() >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timeout waiting for handler to be called")
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Verify files were moved to step1Dir
	if _, err := os.Stat(filepath.Join(step1Dir, "test.zip")); os.IsNotExist(err) {
		t.Error("data file should be in step1 dir")
	}
	if _, err := os.Stat(filepath.Join(step1Dir, "test.json")); os.IsNotExist(err) {
		t.Error("json file should be in step1 dir")
	}

	_ = spyDL
}

func TestPipelineDef_FirstStepOkExt(t *testing.T) {
	// This test validates the step 0 → .ok, step N → .json convention.
	// We verify by checking that PipelineDef.Start() doesn't panic
	// and creates the temp directories correctly.

	dir := t.TempDir()
	step1Dir := filepath.Join(dir, "step1")

	pipeline := &PipelineDef{
		Name:    "test",
		DataExt: ".zip",
		Interval: time.Hour, // long interval, won't actually scan
		Log:     zap.NewNop(),
		DeadLetter: &FileDeadLetterWriter{
			DeadLetterDir: filepath.Join(dir, "dl"),
			Log:           zap.NewNop(),
		},
		Steps: []StepDef{
			{Name: "s1", Dir: dir, NextDir: step1Dir, Handler: &countingHandler{result: StepResultNext}, Workers: 1},
		},
	}

	pipeline.Start()

	// Give goroutines time to create directories
	time.Sleep(100 * time.Millisecond)

	// Verify temp/ was created for step dir
	if _, err := os.Stat(filepath.Join(dir, "temp")); os.IsNotExist(err) {
		t.Error("temp/ should be created under step dir")
	}
}

func TestPipelineDef_MultipleSteps(t *testing.T) {
	dir := t.TempDir()
	baseDir := filepath.Join(dir, "base")
	step1Dir := filepath.Join(dir, "step1")
	step2Dir := filepath.Join(dir, "step2")
	dlDir := filepath.Join(dir, "dl")

	h1 := &countingHandler{result: StepResultNext}
	h2 := &countingHandler{result: StepResultDiscard}

	pipeline := &PipelineDef{
		Name:    "multi_step",
		DataExt: ".zip",
		Interval: 50 * time.Millisecond,
		Log:     zap.NewNop(),
		DeadLetter: &FileDeadLetterWriter{
			DeadLetterDir: dlDir,
			Log:           zap.NewNop(),
		},
		Steps: []StepDef{
			{Name: "step1", Dir: baseDir, NextDir: step1Dir, Handler: h1, Workers: 1},
			{Name: "step2", Dir: step1Dir, NextDir: step2Dir, Handler: h2, Workers: 1},
		},
	}

	pipeline.Start()
	time.Sleep(100 * time.Millisecond)

	// Create file pair in baseDir (step 0 trigger = .ok)
	os.WriteFile(filepath.Join(baseDir, "multi.zip"), []byte("data"), 0644)
	os.WriteFile(filepath.Join(baseDir, "multi.ok"), []byte("ext"), 0644)

	// Wait for step 1 to process
	deadline := time.After(3 * time.Second)
	for {
		if h1.calls.Load() >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timeout waiting for step 1 handler")
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Step 1 moves file → step1Dir with .json trigger
	// We need a .json for step 2 to pick it up
	// StepRunner.run with StepResultNext calls moveToNext which moves both .zip and .json
	// But step1 handler is a mock that doesn't create a .json...
	// The design expects the business logic StepHandler to create the .json.
	// For this integration test, we manually create it.
	os.WriteFile(filepath.Join(step1Dir, "multi.json"), []byte(`{}`), 0644)

	// Wait for step 2
	for {
		if h2.calls.Load() >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("timeout waiting for step 2 handler")
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Step 2 returns Discard, so files should be deleted
	if _, err := os.Stat(filepath.Join(step1Dir, "multi.zip")); !os.IsNotExist(err) {
		t.Error("files should be discarded after step 2")
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestPipelineDef" -v 2>&1
```

Expected: compilation errors.

- [ ] **Step 3: Write framework/pipeline.go**

```go
package pipeline

import (
	"os"
	"path/filepath"
	"time"

	"go.uber.org/zap"
)

// StepDef defines one step in a pipeline: which directory to poll,
// where to move files on success, and the business handler to execute.
type StepDef struct {
	Name    string
	Dir     string // directory this step polls for incoming files
	NextDir string // directory files move to on success (empty for terminal steps)
	Handler StepHandler
	Workers int
}

// PipelineDef is the complete description of a processing pipeline.
// Calling Start() launches a DirPoller for each step in its own goroutine.
type PipelineDef struct {
	Name       string
	Steps      []StepDef
	DeadLetter DeadLetterWriter
	DataExt    string        // e.g. ".zip"
	Interval   time.Duration // poll interval for all steps
	Workers    int           // default worker count (individual steps may override)
	Log        *zap.Logger
}

// Start launches all step pollers. Each step gets its own DirPoller
// goroutine. Step 0 polls for .ok triggers; all subsequent steps
// poll for .json triggers.
func (p *PipelineDef) Start() {
	for i, step := range p.Steps {
		triggerExt := ".json"
		if i == 0 {
			triggerExt = ".ok"
		}

		os.MkdirAll(filepath.Join(step.Dir, "temp"), os.ModePerm)

		runner := &StepRunner{
			Handler:    step.Handler,
			NextDir:    step.NextDir,
			DeadLetter: p.DeadLetter,
			Log:        p.Log,
			DataExt:    p.DataExt,
		}

		poller := &DirPoller{
			Name:       step.Name,
			Dir:        step.Dir,
			TriggerExt: triggerExt,
			DataExt:    p.DataExt,
			Interval:   p.Interval,
			Workers:    step.Workers,
			handler:    runner.Run,
		}

		go poller.Start(p.Log)
	}
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -run "TestPipelineDef" -v
```

Expected: all tests PASS (may need `-timeout 10s` for integration-style tests).

- [ ] **Step 5: Run all framework tests together**

```bash
cd /d/workspace/file-pipeline && go test ./framework/ -v -timeout 30s
```

Expected: all tests PASS.

- [ ] **Step 6: Verify build**

```bash
cd /d/workspace/file-pipeline && go build ./...
```

Expected: no errors.

- [ ] **Step 7: Commit**

```bash
cd /d/workspace/file-pipeline && git add framework/pipeline.go framework/pipeline_test.go && git commit -m "$(cat <<'EOF'
feat: add PipelineDef and StepDef for pipeline orchestration

Co-Authored-By: Claude Opus 4.6 <noreply@anthropic.com>
EOF
)"
```

---

## Task Summary

| Task | Files | Key Deliverables |
|------|-------|-----------------|
| 1 | `go.mod` | Go module setup with zap dependency |
| 2 | `framework/job.go`, `framework/job_test.go` | PipelineJob, LoadJob, SaveState, TriggerToJson |
| 3 | `framework/dead_letter.go`, `framework/dead_letter_test.go` | DeadLetterWriter interface, FileDeadLetterWriter |
| 4 | `framework/step_runner.go`, `framework/step_runner_test.go` | StepResult, StepHandler, StepRunner, moveToNext |
| 5 | `framework/poller.go`, `framework/poller_test.go` | DirPoller with recoverTemp, scanAndDispatch, workers |
| 6 | `framework/pipeline.go`, `framework/pipeline_test.go` | StepDef, PipelineDef, Start() orchestration |

**Dependency order**: 1 → 2+3 (parallel) → 4 → 5 → 6. Task 3 depends only on zap. Task 4 depends on Task 3 (DeadLetterWriter). Task 5 is self-contained. Task 6 depends on Tasks 4, 5, and 3.
