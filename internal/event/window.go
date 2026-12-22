package event

import (
	"encoding/hex"
	"slices"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

const MeteringVersion = "metering/v1"

// Metering 与同一拒绝记录的 Window 分别保存 B1 冻结值和本次有效读数。
type Metering struct {
	Frozen    ports.WindowEvidence `json:"frozen"`
	Conflicts []string             `json:"conflicts"`
}

func MeteringDiff(a, b ports.WindowEvidence) []string {
	var fields []string
	if a.WireBytes != b.WireBytes {
		fields = append(fields, "wire_bytes")
	}
	if a.WireHash != b.WireHash {
		fields = append(fields, "wire_hash")
	}
	if a.Method != b.Method {
		fields = append(fields, "method")
	}
	if a.Window.Revision != b.Window.Revision {
		fields = append(fields, "revision")
	}
	if a.InputTokens != b.InputTokens {
		fields = append(fields, "input_tokens")
	}
	if a.Fingerprint != b.Fingerprint {
		fields = append(fields, "fingerprint")
	}
	return fields
}

// 有效重测须先通过窗口和预算。原始指纹与 B1 的绑定由批前投影复核。
func (d Data) validConflict() bool {
	if d.Code != MeteringVersion || d.Reason != "metering_conflict" || d.Metering == nil || d.Preflight != nil ||
		d.Attempt == "" || d.Basis == "" || d.Command == "" || d.ClaimSeq != 0 || d.Route != "primary" ||
		d.Result != "" || d.Logical != nil || len(d.Wire) != 0 {
		return false
	}
	frozen, fresh := d.Metering.Frozen, *d.Window
	if frozen == fresh || WindowError(frozen) != nil || WindowError(fresh) != nil || fresh.WireBytes > RequestLimit ||
		!slices.Equal(d.Metering.Conflicts, MeteringDiff(frozen, fresh)) {
		return false
	}
	_, _, err := d.Budget.Reserve(fresh, *d.Price)
	return err == nil
}

// ValidWindowConfig 在配置和历史检查中使用相同的范围，减法前先检查数值。
func ValidWindowConfig(w ports.Window, output int) bool {
	if w == (ports.Window{}) {
		return true
	}
	if !w.Enabled() || w.MaxBytes < 0 || w.MaxBytes > 1<<30 || w.TriggerPercent < 0 || w.TriggerPercent > 100 ||
		len(w.Revision) > 256 || !utf8.ValidString(w.Revision) {
		return false
	}
	if w.Tokens == 0 {
		return w.Margin == 0
	}
	return w.Tokens > 0 && w.Tokens <= 1<<30 && output > 0 && output < w.Tokens && w.Margin >= 0 && w.Margin < w.Tokens-output
}

// WindowFingerprint 绑定完整请求和渲染结果。任何输入变化都会触发全量复测。
func WindowFingerprint(e ports.WindowEvidence, route string, logical ports.ModelRequest) string {
	e.Fingerprint = ""
	return Digest([]any{"window/v1", route, logical, e})
}

// WindowError 只读取已记录事实。重放时不调用适配器或分词器。
func WindowError(e ports.WindowEvidence) error {
	w := e.Window
	if !ValidWindowConfig(w, e.OutputTokens) || e.WireBytes <= 0 || e.WireBytes > 1<<30 {
		return ports.ErrConfig
	}
	switch e.Method {
	case ports.TokensUnknown:
		if w.Tokens != 0 || w.ByteUpperBound || e.InputTokens != 0 {
			return ports.ErrWindowUnknown
		}
	case ports.TokensByBytes:
		if !w.ByteUpperBound || e.InputTokens != e.WireBytes {
			return ports.ErrWindowUnknown
		}
	case ports.TokensExact:
		if e.InputTokens <= 0 || e.InputTokens > 1<<30 {
			return ports.ErrWindowUnknown
		}
	default:
		return ports.ErrWindowUnknown
	}
	if w.MaxBytes > 0 && e.WireBytes > w.MaxBytes || w.Tokens > 0 && e.InputTokens > w.Tokens-e.OutputTokens-w.Margin {
		return ports.ErrModelTooLarge
	}
	return nil
}

func validHash(hash string) bool {
	if len(hash) != 64 {
		return false
	}
	_, err := hex.DecodeString(hash)
	return err == nil
}

// ValidWindow 在逻辑请求批次校验指纹，尝试开始后再校验实际传输正文。
func ValidWindow(e ports.WindowEvidence, route string, logical ports.ModelRequest, wire []byte) bool {
	if WindowError(e) != nil || logical.MaxTokens != e.OutputTokens || e.Fingerprint == "" ||
		(route != "primary" && route != "fallback") || !validHash(e.WireHash) {
		return false
	}
	if wire != nil && (e.WireBytes != len(wire) || e.WireHash != Hash(wire)) {
		return false
	}
	return e.Fingerprint == WindowFingerprint(e, route, logical)
}
