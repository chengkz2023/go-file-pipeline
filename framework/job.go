package pipeline

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// PipelineJob 是传递给每个 StepHandler 的工作单元。
// 包含触发器文件路径（.ok 或 .json）、配对的数据文件路径，
// 以及原始 JSON 状态内容（仅 .json 触发器时填充）。
type PipelineJob struct {
	TriggerPath string
	DataPath    string
	RawState    json.RawMessage
}

// LoadJob 从触发器文件路径构建 PipelineJob。
// 对于 .json 触发器，读取并填充 RawState。
// 对于 .ok 触发器（第 0 步），RawState 保持为 nil。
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

// SaveState 将状态以 JSON 格式原子写入 jsonPath。
// 使用 tmp + rename 方式，防止写入过程中崩溃产生损坏文件。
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

// TriggerToJson 将触发器文件路径转换为 .json 路径。
// 例如："/dir/file.ok" → "/dir/file.json"。
func TriggerToJson(triggerPath string) string {
	ext := filepath.Ext(triggerPath)
	return triggerPath[:len(triggerPath)-len(ext)] + ".json"
}
