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
