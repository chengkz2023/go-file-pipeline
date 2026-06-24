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
