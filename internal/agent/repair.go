package agent

import (
	"context"
	"encoding/json"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// repair 的身份只来自未闭合的业务事实。更换租约、增加无关事件或重新编码批次不会改变它。
func (h *handle) repair(ctx context.Context, batch []ports.SessionEvent) error {
	s := h.s
	seen := make(map[string]bool)
	for i, e := range batch {
		var d event.Data
		if json.Unmarshal(e.Payload, &d) != nil {
			return ports.ErrManualRepair
		}
		call := d.CallID
		if d.Message != nil && call == "" {
			call = d.Message.ToolCallID
		}
		if d.Call != nil {
			call = d.Call.ID
		}
		token := s.RepairToken(call, d.Command, e.Type)
		// 已有结果在生成批次前跳过。相同修复仍被要求执行代表投影不一致。
		if seen[token] || s.Repairs[token] {
			return ports.ErrManualRepair
		}
		seen[token] = true
		d.RecoveryToken = token
		batch[i] = event.New(e.Type, d)
	}
	return h.write(ctx, false, batch...)
}
