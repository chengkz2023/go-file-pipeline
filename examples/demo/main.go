package main

import (
	"os"
	"path/filepath"
	"time"

	"file-pipeline/examples/demo/demopipe"
)

func main() {
	// 准备工作目录
	baseDir := filepath.Join(os.TempDir(), "demo_pipeline")
	os.RemoveAll(baseDir) // 清理上次运行的残余

	// 创建目录结构
	for _, d := range []string{
		baseDir,
		filepath.Join(baseDir, "temp"),
		filepath.Join(baseDir, "step1_out"),
		filepath.Join(baseDir, "step2_out"),
		filepath.Join(baseDir, "dead_letter"),
	} {
		os.MkdirAll(d, os.ModePerm)
	}

	// 放入测试文件对：demo.txt + demo.ok
	txtPath := filepath.Join(baseDir, "demo.txt")
	okPath := filepath.Join(baseDir, "demo.ok")
	os.WriteFile(txtPath, []byte("Hello, Pipeline Framework!\nThis is a demo file.\n"), 0644)
	os.WriteFile(okPath, []byte("sample_content_from_ok_file"), 0644)

	// 启动流水线
	pipeline := demopipe.NewDemoPipeline(baseDir)
	pipeline.Start()

	// 等待处理完成（演示用，生产环境应使用 signal 等待）
	time.Sleep(3 * time.Second)

	// 验证结果：文件应对应被 Step3 删除（Discard）
	checkFiles(baseDir)
}

func checkFiles(baseDir string) {
	println("=== 处理结果 ===")

	// baseDir 中应无文件（已被 Step1 取走）
	entries, _ := os.ReadDir(baseDir)
	for _, e := range entries {
		if !e.IsDir() {
			println("[baseDir] 遗留文件:", e.Name())
		}
	}

	// temp 中应无文件
	tempDir := filepath.Join(baseDir, "temp")
	entries, _ = os.ReadDir(tempDir)
	for _, e := range entries {
		println("[temp] 遗留文件:", e.Name())
	}

	// step1_out / step2_out 中应无文件（已流转完毕）
	for _, d := range []string{"step1_out", "step2_out"} {
		entries, _ = os.ReadDir(filepath.Join(baseDir, d))
		var files []string
		for _, e := range entries {
			if !e.IsDir() {
				files = append(files, e.Name())
			}
		}
		if len(files) == 0 {
			println("[" + d + "] 无遗留文件（正常，文件已流向下一步）")
		} else {
			println("[" + d + "] 遗留:", files)
		}
	}

	// dead_letter 应为空
	dlEntries, _ := os.ReadDir(filepath.Join(baseDir, "dead_letter"))
	if len(dlEntries) == 0 {
		println("[dead_letter] 空（无失败文件）")
	} else {
		println("[dead_letter] 有文件（存在失败）:")
		for _, e := range dlEntries {
			println("  -", e.Name())
		}
	}

	println("=== 演示完成 ===")
}
