package pipeline

import (
	"context"
	"fmt"
	"time"
)

// Block 模拟区块链区块
type Block struct {
	Number    uint64
	Hash      string
	TxCount   int
	CreatedAt time.Time
}

// TxResult 模拟 Worker 处理区块内交易后的聚合结果
type TxResult struct {
	BlockNumber uint64
	ProcessedTx int
	WorkerID    int
	Duration    time.Duration
	Err         error
}

// Pipeline 数据流处理管道
type Pipeline struct {
	workerCount int
	bufferSize  int
}

// New 创建 Pipeline 实例
func New(workerCount, bufferSize int) *Pipeline {
	return &Pipeline{
		workerCount: workerCount,
		bufferSize:  bufferSize,
	}
}

// Execute 启动完整流水线：Producer -> Fan-out Workers -> Fan-in Collector
func (p *Pipeline) Execute(ctx context.Context, totalBlocks int) ([]TxResult, error) {
	// TODO: 1. 创建 blockChan 与 resultChan
	// TODO: 2. 启动 Producer 协程生成 1..totalBlocks 数据，完成或被 ctx 取消后关闭 blockChan
	// TODO: 3. 启动 p.workerCount 个 Worker 协程消费 blockChan，结果写入 resultChan
	// TODO: 4. 启动后台监控协程等待所有 Worker 退出 (wg.Wait())，随后安全关闭 resultChan
	// TODO: 5. 聚合读取 resultChan，并监听 ctx.Done()，返回结果切片与可能发生的 context 错误

	return nil, fmt.Errorf("pipeline not implemented")

}
