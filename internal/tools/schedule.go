package tools

import (
	"context"
	"sync"

	"github.com/izhl/z-harness/api/ports"
)

// Result 对应一个声明位置。完成顺序不改变位置。
type Result struct {
	Content string
	Err     error
}

// Schedule 在整组预检与审批后运行。invoke 负责记账并通过 Execute 调用工具。
// 取消后尚未开始的调用只返回上下文错误。独占屏障两侧的操作不会重叠。
func (r *Registry) Schedule(ctx context.Context, calls []ports.ToolCall, parallel int, invoke func(context.Context, int, ports.ToolCall) (string, error)) []Result {
	results := make([]Result, len(calls))
	run := func(i int) {
		if err := ctx.Err(); err != nil {
			results[i].Err = err
			return
		}
		results[i].Content, results[i].Err = invoke(ctx, i, calls[i])
	}
	for start := 0; start < len(calls); {
		end := start
		for end < len(calls) && r.byName[calls[end].Name].spec.ParallelSafe {
			end++
		}
		if start == end {
			run(start)
			start++
			continue
		}
		runPool(start, end, parallel, run)
		start = end
	}
	return results
}

func runPool(start, end, parallel int, run func(int)) {
	n := min(parallel, end-start)
	if n <= 1 {
		for i := start; i < end; i++ {
			run(i)
		}
		return
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(n)
	for range n {
		go func() {
			defer wg.Done()
			for i := range jobs {
				run(i)
			}
		}()
	}
	for i := start; i < end; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
}
