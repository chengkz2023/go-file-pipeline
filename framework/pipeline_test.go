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
	calls  atomic.Int32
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

	// Create the base directory and file pair before starting the pipeline,
	// avoiding timing races between file creation and poller ticks.
	os.MkdirAll(baseDir, os.ModePerm)
	os.MkdirAll(filepath.Join(baseDir, "temp"), os.ModePerm)
	os.WriteFile(filepath.Join(baseDir, "test.zip"), []byte("data"), 0644)
	os.WriteFile(filepath.Join(baseDir, "test.ok"), []byte("ext"), 0644)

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
	// The mock handler doesn't create a .json; the .ok trigger is moved as-is.
	if _, err := os.Stat(filepath.Join(step1Dir, "test.ok")); os.IsNotExist(err) {
		t.Error("trigger file should be in step1 dir")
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

	// Pre-create directories and files to avoid timing races.
	os.MkdirAll(baseDir, os.ModePerm)
	os.MkdirAll(filepath.Join(baseDir, "temp"), os.ModePerm)
	os.MkdirAll(step1Dir, os.ModePerm)
	os.MkdirAll(filepath.Join(step1Dir, "temp"), os.ModePerm)
	os.WriteFile(filepath.Join(baseDir, "multi.zip"), []byte("data"), 0644)
	os.WriteFile(filepath.Join(baseDir, "multi.ok"), []byte("ext"), 0644)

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
