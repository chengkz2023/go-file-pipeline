package pipeline

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"
)

// DirPoller 按定时器扫描目录中的文件对（数据 + 触发器），
// 并将其分发给 worker 协程进行处理。
type DirPoller struct {
	Name       string
	Dir        string
	TriggerExt string        // 第 0 步为 ".ok"，后续步骤为 ".json"
	DataExt    string        // 例如 ".zip"
	Interval   time.Duration
	Workers    int
	taskCh     chan string
	handler    func(triggerPath string, workerID int)
}

// Start 初始化 poller：恢复遗留在 temp 中的文件，
// 创建 worker 池，并按定时器开始扫描。
// 此方法会阻塞；应在 goroutine 中调用。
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

// recoverTemp 将 temp/ 中遗留的文件移回父目录。
// 在启动时调用，用于从崩溃中恢复——文件已被移入 temp/
// 但尚未完成处理的情况。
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

// scanAndDispatch 读取目录中匹配扩展名的触发器文件，
// 将文件对移入 temp/，并将触发器路径发送到任务通道供 worker 处理。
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

		// 先移数据文件，再移触发器。
		// 如果两次 rename 之间崩溃：触发器仍在父目录中，
		// 下一轮扫描会重新处理。
		if err := os.Rename(dataPath, tempData); err != nil {
			continue
		}
		if err := os.Rename(triggerPath, tempTrigger); err != nil {
			os.Rename(tempData, dataPath) // 回滚
			continue
		}
		p.taskCh <- tempTrigger
	}
}

// startWorkers 启动 worker 协程池，从 taskCh 中消费任务。
func (p *DirPoller) startWorkers() {
	for i := 0; i < p.Workers; i++ {
		go func(id int) {
			for triggerPath := range p.taskCh {
				p.handler(triggerPath, id)
			}
		}(i)
	}
}
