package pipeline_test

import (
	"context"
	"lab2-pipeline"
	"testing"
	"time"
)

// 1. 基础管道功能与结果完整性测试
func TestPipelineSuccess(t *testing.T) {
	p := pipeline.New(4, 10)
	total := 50

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	results, err := p.Execute(ctx, total)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(results) != total {
		t.Fatalf("expected %d results, got %d", total, len(results))
	}

	// 校验所有 Block 是否均被处理（无遗漏、无重复）
	seen := make(map[uint64]bool)
	for _, res := range results {
		if seen[res.BlockNumber] {
			t.Fatalf("duplicate block processed: %d", res.BlockNumber)
		}
		seen[res.BlockNumber] = true
	}

}

// 2. 超时与 Context 取消测试（防协程泄漏）
func TestPipelineCancellation(t *testing.T) {
	p := pipeline.New(2, 5)
	total := 1000 // 大量任务，必然触发超时

	// 设置极短的 30ms 超时
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	results, err := p.Execute(ctx, total)
	if err == nil {
		t.Fatal("expected context timeout error, got nil")
	}

	// 收集到的数量应该远小于 total
	if len(results) >= total {
		t.Fatalf("pipeline did not stop on context cancel, processed %d", len(results))
	}
}
