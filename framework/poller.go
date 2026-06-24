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
