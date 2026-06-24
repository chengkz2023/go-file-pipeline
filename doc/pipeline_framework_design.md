# 通用文件处理流水线框架设计

> 以 `X1insFlowCollectPcap` 为参考示例

---

## 一、背景与目标

### 问题

现有的 `X1insFlowCollectPcapHandler` 将来源过滤、EU 审计、X2 分流、PCAP 裁剪、文件上报五个逻辑耦合在单一函数中：

- 任意步骤失败均难以精确定位
- 无中间状态，程序崩溃后无法从中断处恢复
- 不同文件类型的 handler 之间存在大量重复的基础设施代码

### 目标

- **可靠性**：程序崩溃重启后，文件从中断的步骤继续处理，不丢失、不重复
- **可观测性**：每条失败记录携带完整的多态状态，精确定位失败发生在哪一步
- **可复用性**：框架与业务解耦，新增一条流水线只需实现业务逻辑，不改动基础设施
- **步骤可配置**：不同业务的流水线步骤数可在运行时配置

---

## 二、核心设计原则

**文件移动即事务边界**：每个步骤完成后，将数据文件（`.zip`）和状态文件（`.json`）原子移入下一目录。移动成功即代表该步骤已完成，无需额外的分布式锁或数据库记录来标记步骤完成状态。

**`.json` 替代 Redis 作状态载体**：步骤间需要传递的状态（已解析字段、审计结果、配额扣减值等）写入与数据文件同名的 `.json` 文件，随数据文件一起在目录间流转。崩溃恢复时直接读文件，不依赖 Redis 的连通性。

**`recoverTemp` 解决崩溃恢复**：每个 `DirPoller` 启动时先扫描自己目录下的 `temp/`，将其中的文件移回父目录，让下一轮扫描重新捡起。

**幂等执行**：`.json` 中持久化的中间状态（如 `consume` 值）在步骤重跑时用于跳过已完成的副作用操作，防止重复扣减配额等问题。

---

## 三、分层架构

```
┌─────────────────────────────────────────────────────┐
│                      框架层                          │
│   DirPoller        Pipeline        StepRunner        │
│  (目录扫描/         (编排步骤/      (读写 .json/      │
│   temp 管理)         启动 poller)    moveToNext)      │
└─────────────────────────────────────────────────────┘
              ↕ 实现接口 / 注入依赖
┌─────────────────────────────────────────────────────┐
│                      契约层                          │
│  StepHandler       PipelineJob      StepResult       │
│  (业务步骤接口)     (工作单元)       (Next/Discard/   │
│                                      DeadLetter)     │
│  DeadLetterWriter  recoverTemp()                     │
└─────────────────────────────────────────────────────┘
              ↕ 组装 / 实现
┌─────────────────────────────────────────────────────┐
│                      业务层                          │
│  PcapPipeline      EvidePipeline    任意业务 Pipeline │
│  (Step1~4 +        (Step1~2 +       (实现            │
│   PcapState)        EvideState)      StepHandler)    │
└─────────────────────────────────────────────────────┘
```

---

## 四、目录结构

### 框架通用目录约定

每条流水线的 `base_dir` 下包含以下固定子目录：

```
<base_dir>/
  ├── temp/           ← DirPoller 工作区，文件处理期间临时存放于此
  ├── <step_1_dir>/   ← Step 1 handler 的输入目录
  ├── <step_2_dir>/   ← Step 2 handler 的输入目录
  ├── ...
  └── dead_letter/    ← 任意步骤失败的归宿
```

### PCAP 流水线具体目录

```
<base_dir>/
  ├── temp/
  ├── eu_auditing/    ← Step 1 输入
  ├── file_renaming/  ← Step 2 输入
  ├── pcap_editing/   ← Step 3 输入
  ├── cu_auditing/    ← Step 4 输入
  └── dead_letter/
<x2_dir>/             ← X2 分流目录（Step 2 提前退出）
```

### 文件配对规则

每个步骤目录中，数据文件与状态文件同名配对：

```
xxx.zip    ← 数据文件
xxx.json   ← 状态文件（Step 1 生成，替代 .ok）
```

触发源目录（`incoming/`）使用原有的 `.ok` + `.zip` 配对，由 Step 1 将 `.ok` 内容解析后写出 `.json`，并删除 `.ok`。

---

## 五、框架层代码

### 5.1 DirPoller — 目录触发器

```go
// framework/poller.go
package pipeline

type DirPoller struct {
    Name       string
    Dir        string
    TriggerExt string        // Step 0 用 ".ok"，后续步骤用 ".json"
    DataExt    string        // 始终是 ".zip"
    Interval   time.Duration
    Workers    int
    taskCh     chan string   // 投递 trigger 文件路径
    handler    func(triggerPath string, workerID int)
}

func (p *DirPoller) Start(log *zap.Logger) {
    p.recoverTemp(log)       // 必须在 startWorkers 之前
    p.taskCh = make(chan string, 1000)
    p.startWorkers()
    ticker := time.NewTicker(p.Interval)
    defer ticker.Stop()
    for range ticker.C {
        p.scanAndDispatch(log)
    }
}

// recoverTemp 启动时将 temp/ 里的文件移回父目录
// 解决程序崩溃后文件卡在 temp/ 中无法被重新处理的问题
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
        dataName    := strings.TrimSuffix(name, p.TriggerExt) + p.DataExt
        dataPath    := filepath.Join(p.Dir, dataName)
        tempData    := filepath.Join(p.Dir, "temp", dataName)

        // 先移数据文件，再移 trigger
        // 两次 rename 之间崩溃：trigger 还在原目录，下轮重扫时继续处理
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

func (p *DirPoller) startWorkers() {
    for i := 0; i < p.Workers; i++ {
        go func(id int) {
            for triggerPath := range p.taskCh {
                p.handler(triggerPath, id)
            }
        }(i)
    }
}
```

### 5.2 StepRunner — 单步执行器

```go
// framework/step_runner.go
package pipeline

// StepResult 控制当前步骤执行后的走向
type StepResult int

const (
    StepResultNext       StepResult = iota // 移入下一目录
    StepResultDiscard                      // 正常丢弃（如超限）
    StepResultDeadLetter                   // 进死信
)

// StepHandler 业务步骤契约，业务层只需实现这一个方法
type StepHandler interface {
    Handle(triggerPath string, workerID int) (StepResult, string)
}

// StepRunner 负责：执行 handler、依结果路由文件
type StepRunner struct {
    Handler    StepHandler
    NextDir    string
    DeadLetter DeadLetterWriter
    Log        *zap.Logger
    DataExt    string
}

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

// moveToNext 先移 .json 再移 .zip，缩小崩溃窗口
// 崩溃在两次 rename 之间：.json 在下一目录但无 .zip
// → 下一步 poller 扫到 .json 时找不到 .zip，进死信，不会误处理
func moveToNext(dataPath, triggerPath, nextDir string) error {
    os.MkdirAll(nextDir, os.ModePerm)
    if err := os.Rename(triggerPath,
        filepath.Join(nextDir, filepath.Base(triggerPath))); err != nil {
        return err
    }
    return os.Rename(dataPath,
        filepath.Join(nextDir, filepath.Base(dataPath)))
}

func triggerToData(triggerPath, dataExt string) string {
    ext := filepath.Ext(triggerPath)
    return triggerPath[:len(triggerPath)-len(ext)] + dataExt
}
```

### 5.3 DeadLetterWriter — 死信契约

```go
// framework/dead_letter.go
package pipeline

// DeadLetterWriter 死信写入契约
// 框架只负责移文件；写 DB、发告警由业务层注入的实现决定
type DeadLetterWriter interface {
    Write(dataPath, triggerPath, reason string)
}

// FileDeadLetterWriter 基础实现：移文件 + 写旁路记录文件
// 业务层可嵌入此结构体，叠加自己的 DB 写入逻辑
type FileDeadLetterWriter struct {
    DeadLetterDir string
    Log           *zap.Logger
}

func (w *FileDeadLetterWriter) Write(dataPath, triggerPath, reason string) {
    os.MkdirAll(w.DeadLetterDir, os.ModePerm)
    os.Rename(dataPath,    filepath.Join(w.DeadLetterDir, filepath.Base(dataPath)))
    os.Rename(triggerPath, filepath.Join(w.DeadLetterDir, filepath.Base(triggerPath)))

    record := map[string]any{
        "file":      filepath.Base(dataPath),
        "reason":    reason,
        "failed_at": time.Now().Format(time.RFC3339),
    }
    data, _ := json.Marshal(record)
    recPath  := filepath.Join(w.DeadLetterDir, filepath.Base(dataPath)+".dead.json")
    if err := os.WriteFile(recPath, data, 0644); err != nil {
        w.Log.Error("dead letter record write failed",
            zap.String("file", recPath), zap.Error(err))
    }
}
```

### 5.4 Pipeline — 编排器

```go
// framework/pipeline.go
package pipeline

// StepDef 一个步骤的完整定义
type StepDef struct {
    Name    string
    Dir     string      // 本步骤监听的目录
    NextDir string      // 成功后移入的目录（最后一步为空）
    Handler StepHandler
    Workers int
}

// PipelineDef 一条流水线的完整描述
type PipelineDef struct {
    Name       string
    Steps      []StepDef
    DeadLetter DeadLetterWriter
    DataExt    string
    Interval   time.Duration
    Workers    int
    Log        *zap.Logger
}

func (p *PipelineDef) Start() {
    for i, step := range p.Steps {
        triggerExt := ".json"
        if i == 0 {
            triggerExt = ".ok" // 第一步扫 .ok，其余步骤扫 .json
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
```

---

## 六、契约层：状态文件读写

```go
// framework/job.go
package pipeline

// PipelineJob 每个 worker 拿到的工作单元
type PipelineJob struct {
    TriggerPath string          // .json（或 .ok）的绝对路径
    DataPath    string          // 配对的 .zip 绝对路径
    RawState    json.RawMessage // .json 文件内容，由 StepHandler 自行解析
}

// LoadJob 从 trigger 文件路径构建 PipelineJob
func LoadJob(triggerPath, dataExt string) (PipelineJob, error) {
    ext      := filepath.Ext(triggerPath)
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

// SaveState 原子写 .json（tmp + rename，防止写到一半崩溃产生损坏文件）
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
```

---

## 七、业务层：PCAP 流水线接入示例

### 7.1 状态结构

Step 1 从 `.ok` 内容解析出所有字段，写入 `.json`。后续步骤只追加各自产出的状态字段，不再重新解析文件名。

```go
// pipelines/pcap/state.go
package pcap

// PcapState .json 中存储的完整业务状态
type PcapState struct {
    // Step 1 解析并写入，后续步骤只读
    FileName  string `json:"file_name"`
    Ext       string `json:"ext"`         // 原始 .ok 文件内容（ext 字符串）
    CommandId string `json:"command_id"`
    Source    int    `json:"source"`
    UploadDir string `json:"upload_dir"`  // 由 strArr[3] 决定的 in/out/two

    // 各步骤写入
    IsEuAudit bool   `json:"is_eu_audit"` // Step 1 写入
    Consume   uint64 `json:"consume"`     // Step 3 写入；>0 表示已扣减，重跑时跳过
    IsCuAudit bool   `json:"is_cu_audit"` // Step 4 写入
}
```

### 7.2 失败记录三态

`SmmsErrorFileLog` 新增两个字段，配合原有 `IsEuAudit`，形成完整的三态失败记录：

```go
type SmmsErrorFileLog struct {
    // ... 原有字段不变 ...
    IsEuAudit  bool   // Step 1：EU 审计日志是否写入成功
    IsCuAudit  bool   // Step 4：CU 审计日志（含 consume 量）是否写入成功
    IsReported bool   // Step 4：文件是否成功推送到管局
    ErrorMsg   string
    CreatedAt  time.Time
}
```

数据库迁移：

```sql
ALTER TABLE smms_error_file_logs
    ADD COLUMN is_cu_audit  BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN is_reported  BOOLEAN NOT NULL DEFAULT FALSE;
```

### 7.3 死信写入器

在框架 `FileDeadLetterWriter` 基础上叠加 DB 写入：

```go
// pipelines/pcap/dead_letter.go
package pcap

type PcapDeadLetterWriter struct {
    fw.FileDeadLetterWriter
    DB *gorm.DB
}

func (w *PcapDeadLetterWriter) Write(dataPath, triggerPath, reason string) {
    // 先移文件
    w.FileDeadLetterWriter.Write(dataPath, triggerPath, reason)

    // 读取已移入 dead_letter/ 的 .json，提取三态
    state := readStateFromDeadLetter(dataPath, w.DeadLetterDir)

    log := report.SmmsErrorFileLog{
        FileName:   filepath.Base(dataPath),
        ErrorMsg:   reason,
        IsEuAudit:  state.IsEuAudit,
        IsCuAudit:  state.IsCuAudit,
        IsReported: false,
        CreatedAt:  time.Now(),
    }
    w.DB.Create(&log)
}
```

### 7.4 Step 1：EU 审计 + 来源过滤

**目录**：`incoming/` → `eu_auditing/`

**职责**：校验文件名格式 → 企业侧来源过滤 → 写 EU 审计日志 → 生成 `.json` 替换 `.ok`

```go
// pipelines/pcap/step1_eu_audit.go
package pcap

type Step1EUAudit struct{}

func (s *Step1EUAudit) Handle(triggerPath string, workerID int) (fw.StepResult, string) {
    job, err := fw.LoadJob(triggerPath, ".zip")
    if err != nil {
        return fw.StepResultDeadLetter, "load_job_failed:" + err.Error()
    }

    ext    := readOkContent(job.TriggerPath)
    strArr := strings.Split(ext, smms.ADD_SEPARATOR)
    if len(strArr) != 8 {
        return fw.StepResultDeadLetter, "invalid_filename"
    }

    source, _  := strconv.Atoi(strArr[2][0:3])
    commandId  := report.GetCommandIdPcapFile(job.DataPath)
    uploadDir  := resolveUploadDir(strArr)

    if source >= 830 && source != X2_SOURCE {
        return fw.StepResultDeadLetter, "enterprise_source"
    }

    isEuAudit := false
    if source != X2_SOURCE {
        if err := report.AddEUReportLog(job.DataPath, uploadDir,
            commandId, filepath.Base(job.DataPath), 0, ""); err == nil {
            isEuAudit = true
        } else {
            return fw.StepResultDeadLetter, "eu_audit_failed:" + err.Error()
        }
    }

    state := PcapState{
        FileName:  filepath.Base(job.DataPath),
        Ext:       ext,
        CommandId: commandId,
        Source:    source,
        UploadDir: uploadDir,
        IsEuAudit: isEuAudit,
    }

    jsonPath := fw.TriggerToJson(triggerPath)
    if err := fw.SaveState(jsonPath, state); err != nil {
        return fw.StepResultDeadLetter, "save_state_failed:" + err.Error()
    }
    os.Remove(triggerPath) // 删 .ok，使命完成

    return fw.StepResultNext, ""
}
```

### 7.5 Step 2：文件重命名 / X2 分流

**目录**：`eu_auditing/` → `file_renaming/`（X2 来源直接退出到 `x2_dir/`）

**职责**：X2 来源查询 x2_command_id 后移入 x2_dir，流程结束；普通来源透传至下一步

```go
// pipelines/pcap/step2_rename.go
package pcap

type Step2Rename struct{}

func (s *Step2Rename) Handle(triggerPath string, workerID int) (fw.StepResult, string) {
    job, err := fw.LoadJob(triggerPath, ".zip")
    if err != nil {
        return fw.StepResultDeadLetter, "load_job_failed:" + err.Error()
    }

    var state PcapState
    if err := json.Unmarshal(job.RawState, &state); err != nil {
        return fw.StepResultDeadLetter, "parse_state_failed:" + err.Error()
    }

    if state.Source == X2_SOURCE {
        x2CommandId := report.GetX2CommandID(state.CommandId)
        if x2CommandId == 0 {
            return fw.StepResultDeadLetter, "x2_command_id_not_found"
        }
        pcapName, formatPcapName := report.GenerateX2FlowPcapName(
            strconv.FormatInt(x2CommandId, 10), job.DataPath, state.UploadDir, workerID)
        x2FilePath, err := report.RenameZipInnerFile(job.DataPath, pcapName)
        if err != nil {
            return fw.StepResultDeadLetter, "x2_rename_failed:" + err.Error()
        }
        dest := filepath.Join(global.SERVICE_CONF.LoadConf.X1insFlowCollectPcap.X2Dir, formatPcapName)
        if err := os.Rename(x2FilePath, dest); err != nil {
            return fw.StepResultDeadLetter, "x2_move_failed:" + err.Error()
        }
        os.Remove(triggerPath) // X2 分流完成，清理 .json
        return fw.StepResultDiscard, ""
    }

    return fw.StepResultNext, ""
}
```

### 7.6 Step 3：限额检查 + PCAP 裁剪

**目录**：`file_renaming/` → `pcap_editing/`

**职责**：计算未压缩大小 → 查询限额 → 幂等扣减配额 → 按需裁剪 → 持久化 `consume` 到 `.json`

```go
// pipelines/pcap/step3_pcap_edit.go
package pcap

type Step3PcapEdit struct{}

func (s *Step3PcapEdit) Handle(triggerPath string, workerID int) (fw.StepResult, string) {
    job, err := fw.LoadJob(triggerPath, ".zip")
    if err != nil {
        return fw.StepResultDeadLetter, "load_job_failed:" + err.Error()
    }

    var state PcapState
    if err := json.Unmarshal(job.RawState, &state); err != nil {
        return fw.StepResultDeadLetter, "parse_state_failed:" + err.Error()
    }

    totalSize, err := utils.TotalUncompressedSize(job.DataPath)
    if err != nil {
        return fw.StepResultDeadLetter, "size_calc_failed:" + err.Error()
    }

    commandID, err := strconv.Atoi(state.CommandId)
    if err != nil {
        return fw.StepResultDeadLetter, "bad_command_id:" + err.Error()
    }

    limitSize, err := pcapSizeManager.SetLimit(commandID, global.SERVICE_DB)
    if err != nil {
        return fw.StepResultDeadLetter, "set_limit_failed:" + err.Error()
    }

    // 幂等：.json 里已有 consume 说明上次已扣减，直接复用，跳过 TryConsume
    consume := state.Consume
    if consume == 0 {
        consume = pcapSizeManager.TryConsume(state.CommandId, totalSize)
        if consume == 0 {
            return fw.StepResultDiscard, "" // 超限丢弃
        }
        // 立即持久化，防止崩溃后重跑时二次扣减
        state.Consume = consume
        if err := fw.SaveState(triggerPath, state); err != nil {
            pcapSizeManager.Refund(state.CommandId, consume) // 写盘失败：归还配额
            return fw.StepResultDeadLetter, "save_state_failed:" + err.Error()
        }
    }

    if pcapSizeNeedTruncate(totalSize, consume, limitSize) {
        if err := truncatePcapFile(job.DataPath, int64(consume)); err != nil && limitSize != consume {
            return fw.StepResultDeadLetter, "truncate_failed:" + err.Error()
        }
    }

    return fw.StepResultNext, ""
}
```

### 7.7 Step 4：CU 审计 + 上报

**目录**：`cu_auditing/` → 删除

**职责**：从 `.json` 读取 `consume` → 写 CU 审计日志 → 上报 → 写含完整三态的 error log

```go
// pipelines/pcap/step4_upload.go
package pcap

type Step4Upload struct {
    UploadDir string
}

func (s *Step4Upload) Handle(triggerPath string, workerID int) (fw.StepResult, string) {
    job, err := fw.LoadJob(triggerPath, ".zip")
    if err != nil {
        return fw.StepResultDeadLetter, "load_job_failed:" + err.Error()
    }

    var state PcapState
    if err := json.Unmarshal(job.RawState, &state); err != nil {
        return fw.StepResultDeadLetter, "parse_state_failed:" + err.Error()
    }

    // CU 审计（此时 consume 已知）
    if filepath.Ext(job.DataPath) == smms.ZIP_FILE_SUFFIX {
        if err := report.AddEUReportLog(job.DataPath, state.UploadDir, state.CommandId,
            filepath.Base(job.DataPath), int(state.Consume), ""); err == nil {
            state.IsCuAudit = true
            fw.SaveState(triggerPath, state) // 持久化，失败无妨继续上报
        }
    }

    // 上报
    var smmsErrLog report.SmmsErrorFileLog
    var reportErr error
    if global.SERVICE_CONF.LoadConf.SendMode == "upload" {
        if s.UploadDir == "" {
            return fw.StepResultDeadLetter, "upload_dir_not_configured"
        }
        smmsErrLog, reportErr = report.ReportFileUpload(
            state.UploadDir, state.Ext, job.DataPath, true, s.UploadDir, workerID)
    } else {
        smmsErrLog, reportErr = report.ReportFileFtp(
            state.UploadDir, state.Ext, job.DataPath, true)
    }

    // 三态写入 error log
    smmsErrLog.IsEuAudit  = state.IsEuAudit
    smmsErrLog.IsCuAudit  = state.IsCuAudit
    smmsErrLog.IsReported = reportErr == nil
    addErrorLog(smmsErrLog, reportErr)

    if reportErr != nil {
        // consume 已扣，.json 中的 consume 值保留，防止人工重新投递时二次扣减
        return fw.StepResultDeadLetter, "report_failed:" + reportErr.Error()
    }

    return fw.StepResultDiscard, "" // 成功，StepRunner 会删除文件
}
```

### 7.8 流水线组装

```go
// pipelines/pcap/pipeline.go
package pcap

func NewPcapPipeline(baseDir, uploadDir string, log *zap.Logger) *fw.PipelineDef {
    eu       := filepath.Join(baseDir, "eu_auditing")
    renaming := filepath.Join(baseDir, "file_renaming")
    editing  := filepath.Join(baseDir, "pcap_editing")
    cuDir    := filepath.Join(baseDir, "cu_auditing")
    dlDir    := filepath.Join(baseDir, "dead_letter")

    for _, d := range []string{eu, renaming, editing, cuDir, dlDir} {
        os.MkdirAll(d, os.ModePerm)
    }

    return &fw.PipelineDef{
        Name:     "pcap_pipeline",
        DataExt:  ".zip",
        Interval: time.Second,
        Log:      log,
        DeadLetter: &PcapDeadLetterWriter{
            FileDeadLetterWriter: fw.FileDeadLetterWriter{
                DeadLetterDir: dlDir,
                Log:           log,
            },
            DB: global.SERVICE_DB,
        },
        Steps: []fw.StepDef{
            {Name: "eu审计",    Dir: baseDir,  NextDir: eu,       Handler: &Step1EUAudit{},                   Workers: 10},
            {Name: "文件重命名", Dir: eu,       NextDir: renaming, Handler: &Step2Rename{},                    Workers: 10},
            {Name: "pcap裁剪",  Dir: renaming, NextDir: editing,  Handler: &Step3PcapEdit{},                  Workers: 10},
            {Name: "cu上报",    Dir: editing,  NextDir: cuDir,    Handler: &Step4Upload{UploadDir: uploadDir}, Workers: 10},
        },
    }
}
```

### 7.9 启动入口

```go
// 在 InitReportMonitorByDirPolling 中调用
func InitPipelines() {
    log := global.CU_LOG

    pcap.NewPcapPipeline(
        global.SERVICE_CONF.LoadConf.X1insFlowCollectPcap.Dir,
        global.SERVICE_CONF.LoadConf.X1insFlowCollectPcap.UploadDir,
        log,
    ).Start()

    // 未来新增流水线只需一行：
    // evide.NewEvidePipeline(...).Start()
    // sample.NewSamplePipeline(...).Start()
}
```

---

## 八、崩溃恢复全景

```
程序重启
    │
    ▼ 每个 DirPoller.Start() 调用 recoverTemp()
    │   各目录下 temp/ 中的文件全部移回父目录
    │
    ▼ 各 poller 正常启动，扫描目录下的 .ok / .json
    │
    ├── Step 1 目录发现文件：
    │   .json 不存在（崩溃在 SaveState 之前）→ 从头执行，幂等
    │   .json 已存在（崩溃在 moveToNext 之前）→ 重写 .json，重新移动，幂等
    │
    ├── Step 3 目录发现文件：
    │   .json 中 consume == 0 → 正常执行 TryConsume
    │   .json 中 consume > 0  → 跳过 TryConsume，直接使用已有值，防止二次扣减
    │
    └── Step 4 目录发现文件：
        .json 中 IsCuAudit == false → 重新执行 CU 审计（AddEUReportLog 幂等）
        .json 中 IsCuAudit == true  → 跳过审计，直接上报
```

**Redis 在新方案中的职责**：仅用于 `PcapSizeManager` 的限额计数，不再承担步骤间状态传递。Redis 抖动或重启只影响配额精度，不影响文件处理的完整性与正确性。

---

## 九、框架与业务的职责边界

| 职责 | 框架层 | 业务层 |
|---|---|---|
| 目录扫描 / temp 管理 | `DirPoller` | — |
| 崩溃恢复 | `recoverTemp` | — |
| 文件移动 / 死信路由 | `StepRunner` | — |
| 状态文件原子写 | `SaveState` | — |
| 步骤编排 / poller 启动 | `PipelineDef.Start` | — |
| 步骤业务逻辑 | — | 实现 `StepHandler.Handle` |
| 状态结构定义 | `PipelineJob.RawState`（泛型） | 定义具体 `XxxState` struct |
| 死信 DB 写入 / 告警 | `FileDeadLetterWriter`（基础） | 实现 `DeadLetterWriter` |
| 流水线步骤组装 | — | `NewXxxPipeline` 函数 |

**新增一条流水线只需三件事**：

1. 定义 `XxxState` struct
2. 为每个步骤实现 `StepHandler`
3. 写一个 `NewXxxPipeline` 组装函数

框架层代码无需改动。

---

## 十、死信运维指南

死信目录只做归档，不自动重试。每条死信在 DB 中有完整三态记录，运维按以下逻辑决策：

| IsEuAudit | IsCuAudit | IsReported | 失败阶段 | 建议处理 |
|---|---|---|---|---|
| false | false | false | Step 1 | 检查 EU 审计服务，修复后将文件投回 `incoming/` |
| true | false | false | Step 2 或 Step 3 | 检查 X2 配置或裁剪逻辑，将文件投回对应步骤目录 |
| true | false | false | Step 4 上报前 | 直接将文件投入 `cu_auditing/`，跳过 Step 1-3 |
| true | true | false | Step 4 上报时 | 检查网络 / FTP 服务，修复后重试上报 |

> **注意**：Step 3 失败进死信时，`consume` 值已写入 `.json` 且配额已扣减。人工重新投递前，如需归还配额，应先调用 `pcapSizeManager.Refund`，并将 `.json` 中的 `consume` 清零后再投递。
