# Lab 2: Pipeline-Lab (Concurrent Data Stream & Fan-out/Fan-in)

> **目标**：实现一个带缓冲队列、多 Worker 并发解码、结果聚合与 Context 熔断控制的区块流处理流水线。
> **核心考核**：Goroutine 扇出/扇入（Fan-out/Fan-in）、Channel 安全关闭（Sender 负责 Close）、`sync.WaitGroup` 协作、`context.Context` 级联取消。

---

## 1. 架构流向图
```text
[ Producer 协程 ] ──(blockChan)──┬──▶ [ Worker 1 ] ──(resultChan)──┐
                                 ├──▶ [ Worker 2 ] ────────────────┼──▶ [ Collector 协程 ]
                                 └──▶ [ Worker N ] ────────────────┘

```

---

## 2. 接口规范 (Interface Spec)

```go
type Block struct {
    Number    uint64
    Hash      string
    TxCount   int
    CreatedAt time.Time
}

type TxResult struct {
    BlockNumber uint64
    ProcessedTx int
    WorkerID    int
    Duration    time.Duration
    Err         error
}

type Pipeline struct {
    workerCount int
    bufferSize  int
}

func New(workerCount, bufferSize int) *Pipeline
func (p *Pipeline) Execute(ctx context.Context, totalBlocks int) ([]TxResult, error)

```

---

## 3. 核心约束与避坑法则

1. **[Rule 1] Sender 负责 Close**：
* `blockChan` 必须在 Producer 生产完所有数据后由 Producer 协程主动 `close`。
* `resultChan` 必须在所有 Worker 执行完毕（`wg.Wait()` 结束）后由单独的协调协程 `close`。


2. **[Rule 2] Context 响应防阻塞**：
* 向 channel 发送数据时必须使用 `select` 监听 `case <-ctx.Done():`，防止下游熔断退出时上游永远阻塞在 `chan <- data` 导致 Goroutine 泄漏。


3. **[Rule 3] 零数据竞态**：
* 必须通过 GitHub Actions 的 `go test -v -race ./...` 检查。
