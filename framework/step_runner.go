package pipeline

import (
	"os"
	"path/filepath"

	"go.uber.org/zap"
)

// StepResult 控制步骤处理器执行后文件对的路由走向。
type StepResult int

const (
	StepResultNext       StepResult = iota // 移入下一目录
	StepResultDiscard                      // 删除两个文件（正常终止）
	StepResultDeadLetter                   // 移入死信队列
)

// StepHandler 是单个流水线步骤的业务逻辑契约。
// 每个步骤实现 Handle；框架根据 StepResult 处理文件路由。
type StepHandler interface {
	Handle(triggerPath string, workerID int) (StepResult, string)
}

// StepRunner 执行 StepHandler 并根据结果路由文件。
type StepRunner struct {
	Handler    StepHandler
	NextDir    string
	DeadLetter DeadLetterWriter
	Log        *zap.Logger
	DataExt    string
}

// Run 调用处理器，然后根据结果移动、删除或死信处理文件对。
func (r *StepRunner) Run(triggerPath string, workerID int) {
	result, reason := r.Handler.Handle(triggerPath, workerID)
	dataPath := triggerToData(triggerPath, r.DataExt)

	switch result {
	case StepResultNext:
		// 若 handler 已将 .ok 替换为 .json（第 0 步的典型模式），
		// 自动切换到 .json 作为新的触发器文件。
		actualTrigger := triggerPath
		if _, err := os.Stat(triggerPath); os.IsNotExist(err) {
			if filepath.Ext(triggerPath) == ".ok" {
				actualTrigger = TriggerToJson(triggerPath)
			}
		}
		if err := moveToNext(dataPath, actualTrigger, r.NextDir); err != nil {
			r.Log.Error("moveToNext failed",
				zap.String("file", dataPath), zap.Error(err))
			r.DeadLetter.Write(dataPath, actualTrigger, "move_failed:"+err.Error())
		}
	case StepResultDiscard:
		os.Remove(dataPath)
		os.Remove(triggerPath)
	case StepResultDeadLetter:
		r.DeadLetter.Write(dataPath, triggerPath, reason)
	}
}

// moveToNext 将触发器文件（.json）先于数据文件移入 nextDir。
// 先移 .json 确保如果两次 rename 之间发生崩溃，
// 下一步的 poller 会发现有 .json 但无 .zip，将其送入死信，
// 而不会静默丢失数据文件。
func moveToNext(dataPath, triggerPath, nextDir string) error {
	os.MkdirAll(nextDir, os.ModePerm)
	if err := os.Rename(triggerPath,
		filepath.Join(nextDir, filepath.Base(triggerPath))); err != nil {
		return err
	}
	return os.Rename(dataPath,
		filepath.Join(nextDir, filepath.Base(dataPath)))
}

// triggerToData 从触发器文件路径推导数据文件路径。
// 例如：triggerToData("/dir/file.json", ".zip") → "/dir/file.zip"。
func triggerToData(triggerPath, dataExt string) string {
	ext := filepath.Ext(triggerPath)
	return triggerPath[:len(triggerPath)-len(ext)] + dataExt
}
