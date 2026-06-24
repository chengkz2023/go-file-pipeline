package pipeline

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestTriggerToJson(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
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
