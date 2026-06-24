# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Go module (`file-pipeline`) implementing a generic file processing pipeline framework. The framework decouples infrastructure (directory polling, crash recovery, file routing) from business logic, enabling reliable multi-step file processing pipelines.

Full design: `doc/pipeline_framework_design.md`

## Build & Test

This is a standard Go module. As of now, no source code has been written — the project exists as a design document.

```bash
go build ./...       # build all packages
go test ./...        # run all tests
go test -run TestX   # run a single test
```

No linting or CI tooling has been configured yet.

## Architecture

The framework has three layers:

**Framework layer** (`framework/` — planned, not yet written):
- `DirPoller` — scans a directory on a ticker, moves file pairs (data + trigger) into `temp/`, dispatches to workers. On startup, `recoverTemp()` moves any stranded `temp/` files back to the parent directory for re-processing (crash recovery).
- `StepRunner` — calls the business `StepHandler`, then routes the file pair based on result: `Next` (move to next directory), `Discard` (delete), or `DeadLetter` (move to dead letter).
- `PipelineDef` — orchestrates a sequence of steps; each step gets its own `DirPoller` + `StepRunner`.

**Contract layer** (`framework/`):
- `StepHandler` interface — business steps implement `Handle(triggerPath, workerID) (StepResult, string)`.
- `PipelineJob` / `LoadJob` / `SaveState` — read `.json` state files, atomically write state via `tmp + rename`.
- `DeadLetterWriter` interface — extensible dead letter handling (base impl moves files to `dead_letter/`).

**Business layer** (`pipelines/<name>/`):
- Defines an `XxxState` struct for step-to-step state.
- Implements `StepHandler` for each step.
- Writes a `NewXxxPipeline` assembly function.

## Core Design Principles

- **File move = transaction boundary**: Completing a step means atomically moving the data file (`.zip`) and state file (`.json`) to the next directory.
- **`.json` as state carrier** (not Redis): Step-to-step state lives in a JSON file paired with the data file. Survives restarts without external dependencies.
- **Crash recovery via `recoverTemp`**: Each `DirPoller` on startup moves any files stranded in its `temp/` back to the parent directory for re-scan.
- **Idempotent execution via persisted state**: Steps check `.json` fields (e.g., `consume > 0`) to skip already-completed side effects on re-run.

## Directory Convention

Each pipeline's base directory:
```
<base_dir>/
  ├── temp/           ← DirPoller working area
  ├── <step_N_dir>/   ← output of step N, input of step N+1
  └── dead_letter/    ← failed files
```

File pairs: `xxx.zip` (data) + `xxx.json` (state). Step 0 uses `.ok` as the trigger file (consumed by Step 1 which generates `.json`).

## Adding a New Pipeline

Three things needed — framework code stays untouched:
1. Define `XxxState` struct
2. Implement `StepHandler` for each step
3. Write a `NewXxxPipeline` assembly function that creates a `PipelineDef` and calls `.Start()`
