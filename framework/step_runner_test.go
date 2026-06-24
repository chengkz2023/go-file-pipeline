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
		name    string
		trigger string
		dataExt string
		want    string
	}{
		{".ok -> .zip", "/dir/file.ok", ".zip", "/dir/file.zip"},
		{".json -> .zip", "/dir/file.json", ".zip", "/dir/file.zip"},
		{".json -> .dat", "/dir/file.json", ".dat", "/dir/file.dat"},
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
