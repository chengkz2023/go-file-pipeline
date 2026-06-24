// Package demopipe 是一个多步文件处理的完整使用示例。
// 演示了框架的三个接入步骤：
//   1. 定义状态结构体（DemoState）
//   2. 为每个步骤实现 StepHandler
//   3. 编写组装函数（NewDemoPipeline）
//
// 流水线流程：读取 → 校验 → 完成标记
//   输入: base_dir/xxx.txt + xxx.ok
//   Step1: 读取 .ok 内容，写入 .json 状态
//   Step2: 校验 .txt 文件大小，记录到状态
//   Step3: 标记完成，删除文件（流程结束）
package demopipe

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"go.uber.org/zap"

	fw "file-pipeline/framework"
)

// DemoState 是步骤间传递的状态结构体。
// 每个步骤追加自己产出的字段，后续步骤只读前序状态。
type DemoState struct {
	FileName      string `json:"file_name"`       // Step1 写入
	OkContent     string `json:"ok_content"`       // Step1 写入：.ok 文件内容
	FileSize      int64  `json:"file_size"`        // Step2 写入：数据文件大小
	Step1Complete bool   `json:"step1_complete"`   // Step1 写入：标记已完成
	Step2Complete bool   `json:"step2_complete"`   // Step2 写入：标记已完成
	Step3Complete bool   `json:"step3_complete"`   // Step3 写入：标记已完成
}

// Step1ReadOk 读取 .ok 文件内容，解析后生成 .json 状态文件。
// 对应目录：base_dir/ → step1_out/
// 触发文件：.ok
type Step1ReadOk struct{}

func (s *Step1ReadOk) Handle(triggerPath string, workerID int) (fw.StepResult, string) {
	// 读取 .ok 文件内容
	data, err := os.ReadFile(triggerPath)
	if err != nil {
		return fw.StepResultDeadLetter, "read_ok_failed:" + err.Error()
	}

	// 构建初始状态
	state := DemoState{
		FileName:      filepath.Base(fw.TriggerToJson(triggerPath)), // 仅示意，实际应为数据文件名
		OkContent:     string(data),
		Step1Complete: true,
	}

	// 原子写入 .json，替代 .ok
	jsonPath := fw.TriggerToJson(triggerPath)
	if err := fw.SaveState(jsonPath, state); err != nil {
		return fw.StepResultDeadLetter, "save_state_failed:" + err.Error()
	}

	// 删除 .ok（使命完成）
	os.Remove(triggerPath)

	return fw.StepResultNext, ""
}

// Step2Validate 校验数据文件，记录文件大小到状态。
// 对应目录：step1_out/ → step2_out/
// 触发文件：.json
type Step2Validate struct{}

func (s *Step2Validate) Handle(triggerPath string, workerID int) (fw.StepResult, string) {
	// 加载前一步写入的 .json 状态
	job, err := fw.LoadJob(triggerPath, ".txt")
	if err != nil {
		return fw.StepResultDeadLetter, "load_job_failed:" + err.Error()
	}

	var state DemoState
	if err := json.Unmarshal(job.RawState, &state); err != nil {
		return fw.StepResultDeadLetter, "parse_state_failed:" + err.Error()
	}

	// 校验数据文件是否存在
	info, err := os.Stat(job.DataPath)
	if err != nil {
		return fw.StepResultDeadLetter, "data_file_missing:" + err.Error()
	}

	// 追加本步骤产出的状态
	state.FileSize = info.Size()
	state.Step2Complete = true

	// 回写 .json（原子写）
	if err := fw.SaveState(triggerPath, state); err != nil {
		return fw.StepResultDeadLetter, "save_state_failed:" + err.Error()
	}

	return fw.StepResultNext, ""
}

// Step3Finalize 标记流程完成，删除文件对。
// 对应目录：step2_out/ → （无，流程结束）
// 触发文件：.json
type Step3Finalize struct{}

func (s *Step3Finalize) Handle(triggerPath string, workerID int) (fw.StepResult, string) {
	// 加载状态
	job, err := fw.LoadJob(triggerPath, ".txt")
	if err != nil {
		return fw.StepResultDeadLetter, "load_job_failed:" + err.Error()
	}

	var state DemoState
	if err := json.Unmarshal(job.RawState, &state); err != nil {
		return fw.StepResultDeadLetter, "parse_state_failed:" + err.Error()
	}

	// 幂等检查：已完成则直接丢弃
	if state.Step3Complete {
		return fw.StepResultDiscard, ""
	}

	// 标记完成
	state.Step3Complete = true
	_ = fw.SaveState(triggerPath, state) // 失败无妨

	// Discard 会让 StepRunner 删除文件对，流程结束
	return fw.StepResultDiscard, ""
}

// NewDemoPipeline 组装一条演示流水线。
// baseDir 是流水线的工作根目录。
func NewDemoPipeline(baseDir string) *fw.PipelineDef {
	step1Out := filepath.Join(baseDir, "step1_out")
	step2Out := filepath.Join(baseDir, "step2_out")
	deadLetter := filepath.Join(baseDir, "dead_letter")

	return &fw.PipelineDef{
		Name:    "demo_pipeline",
		DataExt: ".txt",
		Interval: 500 * time.Millisecond,
		Log:     zap.NewNop(),
		Steps: []fw.StepDef{
			{
				Name:    "读取ok文件",
				Dir:     baseDir,   // 监听 baseDir 中的 .ok + .txt
				NextDir: step1Out,  // 完成后移入 step1_out
				Handler: &Step1ReadOk{},
				Workers: 1,
			},
			{
				Name:    "校验文件大小",
				Dir:     step1Out,  // 监听 step1_out 中的 .json + .txt
				NextDir: step2Out,  // 完成后移入 step2_out
				Handler: &Step2Validate{},
				Workers: 1,
			},
			{
				Name:    "完成标记",
				Dir:     step2Out,  // 监听 step2_out 中的 .json + .txt
				NextDir: "",       // 末尾步骤，无需 NextDir
				Handler: &Step3Finalize{},
				Workers: 1,
			},
		},
		DeadLetter: &fw.FileDeadLetterWriter{
			DeadLetterDir: deadLetter,
		},
	}
}
