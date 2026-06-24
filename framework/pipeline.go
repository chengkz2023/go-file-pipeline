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
