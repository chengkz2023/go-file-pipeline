package pipeline

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"go.uber.org/zap"
)

// DeadLetterWriter 是处理文件处理失败的契约。
// 当步骤失败时框架调用 Write；实现决定如何持久化和告警
//（文件移动、数据库写入、通知等）。
type DeadLetterWriter interface {
	Write(dataPath, triggerPath, reason string)
}

// FileDeadLetterWriter 是 DeadLetterWriter 的基础实现。
// 将数据和触发器文件移入 DeadLetterDir，并写入一份
// 包含失败元数据的 .dead.json 记录。
// 业务层可以嵌入此结构体并覆写 Write，在文件移动之上叠加
// 数据库写入或告警逻辑。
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
