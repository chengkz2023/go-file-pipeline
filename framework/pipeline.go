package pipeline

import (
	"os"
	"path/filepath"
	"time"

	"go.uber.org/zap"
)

// StepDef 定义流水线中的一个步骤：监听哪个目录、
// 成功后文件移入哪个目录，以及执行的业务处理器。
type StepDef struct {
	Name    string
	Dir     string // 本步骤监听传入文件的目录
	NextDir string // 成功后文件移入的目录（末尾步骤可为空）
	Handler StepHandler
	Workers int
}

// PipelineDef 是一条处理流水线的完整描述。
// 调用 Start() 会为每个步骤启动一个 DirPoller（各自在独立的 goroutine 中运行）。
type PipelineDef struct {
	Name       string
	Steps      []StepDef
	DeadLetter DeadLetterWriter
	DataExt    string        // 例如 ".zip"
	Interval   time.Duration // 所有步骤的轮询间隔
	Workers    int           // 默认 worker 数量（各步骤可单独覆盖）
	Log        *zap.Logger
}

// Start 启动所有步骤的 poller。每个步骤获得独立的 DirPoller goroutine。
// 第 0 步轮询 .ok 触发器；后续步骤轮询 .json 触发器。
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
