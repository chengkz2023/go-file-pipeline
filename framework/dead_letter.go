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
