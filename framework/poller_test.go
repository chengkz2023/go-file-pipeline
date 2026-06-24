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
