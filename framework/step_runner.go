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
// E.g., triggerToData("/dir/file.json", ".zip") -> "/dir/file.zip".
func triggerToData(triggerPath, dataExt string) string {
	ext := filepath.Ext(triggerPath)
	return triggerPath[:len(triggerPath)-len(ext)] + dataExt
}
