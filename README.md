# file-pipeline

通用文件处理流水线框架。将基础设施（目录轮询、崩溃恢复、文件路由）与业务逻辑解耦，实现可靠的多步文件处理流水线。

## 设计原则

- **文件移动即事务边界** — 步骤完成后原子移动 `.zip` + `.json` 至下一目录
- **`.json` 替代 Redis 作状态载体** — 步骤间状态随文件流转，崩溃恢复不依赖外部服务
- **`recoverTemp` 崩溃恢复** — 启动时自动将 `temp/` 中遗留文件移回父目录重新处理
- **幂等执行** — 通过持久化的中间状态（如 `consume > 0`）跳过已完成操作

## 架构

```
┌──────────────────────────────────────────┐
│              框架层 (framework/)           │
│  DirPoller     PipelineDef     StepRunner │
├──────────────────────────────────────────┤
│              契约层 (framework/)           │
│  StepHandler   PipelineJob     DeadLetter │
├──────────────────────────────────────────┤
│           业务层 (pipelines/<name>/)       │
│  XxxState  +  StepHandler  +  组装函数     │
└──────────────────────────────────────────┘
```

## 快速开始

```bash
go build ./...        # 构建
go test ./...         # 运行测试
```

## 目录约定

```
<base_dir>/
├── temp/            ← DirPoller 工作区
├── <step_N_dir>/    ← 步骤输出目录
└── dead_letter/     ← 失败文件归档
```

文件配对：`xxx.zip`（数据）+ `xxx.json`（状态），第 0 步使用 `.ok` 作触发器。

## 使用示例

参见 `examples/demo/`，一个三步流水线（读取 → 校验 → 完成标记）：

```go
pipeline := demopipe.NewDemoPipeline("/tmp/demo_pipeline")
pipeline.Start()
```

## 新增一条流水线

框架代码无需改动，只需三步：

1. 定义 `XxxState` 结构体
2. 为每个步骤实现 `StepHandler` 接口
3. 编写 `NewXxxPipeline` 组装函数
