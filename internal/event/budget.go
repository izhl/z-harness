package event

import (
	"errors"

	"github.com/izhl/z-harness/api/ports"
)

// LedgerLimit 为会话、轮次和费用累计值的共同上界，配置可以进一步收紧。
const LedgerLimit int64 = 1 << 62

// DefaultTokenBudget 是未指定额度时会话和回合共用的 token 上限。
const DefaultTokenBudget int64 = 1 << 20

// HasDefaultLimits 只判断数值。显式指定同样的值仍然是硬预算。
func HasDefaultLimits(sessionTokens, turnTokens, costMicros int64) bool {
	return sessionTokens == DefaultTokenBudget && turnTokens == DefaultTokenBudget && costMicros == 0
}

// Variance 保留相对预留的有符号差额。超出累计容量的用量只留证，不伪造结算。
type Variance = ports.BudgetVariance

// Totals 先约束两个乘数，单项至多 2^60，和至多 2^61。
func Totals(in, out int64, p ports.Price) (int64, int64, bool) {
	if in < 0 || out < 0 || in > 1<<30 || out > 1<<30 || p.InputMicros < 0 || p.InputMicros > 1<<30 || p.OutputMicros < 0 || p.OutputMicros > 1<<30 {
		return 0, 0, false
	}
	return in + out, in*p.InputMicros + out*p.OutputMicros, true
}

// Budget 保存预检时可用的余额。换路时包含上一尝试即将结算的用量。
type Budget struct {
	Hard         bool  `json:"hard"`
	SessionLimit int64 `json:"session_limit"`
	TurnLimit    int64 `json:"turn_limit"`
	CostLimit    int64 `json:"cost_limit"`
	SessionLeft  int64 `json:"session_left"`
	TurnLeft     int64 `json:"turn_left"`
	CostLeft     int64 `json:"cost_left"`
}

// 证据保留原配置和原余额。限额为零的费用余额是已用金额的负值。
func remaining(limit, left int64) int64 {
	if limit < 0 || left > limit || left < limit-LedgerLimit {
		return -1
	}
	if limit == 0 || limit > LedgerLimit {
		return LedgerLimit - (limit - left)
	}
	return left
}

func (b Budget) Exceeded(tokens, cost int64) string {
	switch {
	case tokens > remaining(b.SessionLimit, b.SessionLeft):
		return "session_tokens"
	case tokens > remaining(b.TurnLimit, b.TurnLeft):
		return "turn_tokens"
	case cost > remaining(b.CostLimit, b.CostLeft):
		return "cost_micros"
	}
	return ""
}

// Reserve 由在线准入和离线复算共用。隐式资源保护只作估计，不能用于硬额度。
func (b Budget) Reserve(w ports.WindowEvidence, p ports.Price) (int64, int64, error) {
	if b.Hard && w.Method == ports.TokensUnknown {
		return 0, 0, errors.Join(ports.ErrLimit, ports.ErrWindowUnknown)
	}
	in, out := int64(w.InputTokens), int64(w.OutputTokens)
	if w.Method == ports.TokensUnknown {
		in = int64(w.WireBytes)
	}
	total, cost, ok := Totals(in, out, p)
	if !ok || b.SessionLimit < 1 || b.TurnLimit < 1 || b.CostLimit < 0 {
		return 0, 0, ports.ErrConfig
	}
	if b.Exceeded(total, cost) != "" {
		return total, cost, ports.ErrLimit
	}
	return total, cost, nil
}

// Refusal 返回按预留顺序最先触发的限制。缺少可信计量时不能用零读数推断余额是否足够。
func (b Budget) Refusal(w ports.WindowEvidence, p ports.Price) string {
	tokens, cost, err := b.Reserve(w, p)
	if errors.Is(err, ports.ErrWindowUnknown) {
		return "metering"
	}
	if errors.Is(err, ports.ErrLimit) {
		return b.Exceeded(tokens, cost)
	}
	return ""
}

const (
	RequestLimit     = 8 << 20
	PreflightVersion = "preflight/v2"
	BudgetRule       = "budget-result/v1"
	RetryStopVersion = "retry-stop/v1"
)

// RetryStop 只引用原尝试。等待或计量中止没有可复算的完整报文，不伪造预检读数。
func RetryStop(command ports.CommandID, attempt ports.AttemptID, basis, reason string) Data {
	return Data{Code: RetryStopVersion, Command: command, Attempt: attempt, Basis: basis, Reason: reason}
}

// Preflight 指明第一个拒绝的检查点。硬上限发生在分词前，logical 阶段还没有报文。
type Preflight struct {
	Rule         string `json:"rule,omitempty"` // 早期 v2 预算拒绝没有触发项
	Stage        string `json:"stage"`
	Limit        int    `json:"limit,omitempty"`
	LogicalBytes int    `json:"logical_bytes,omitempty"`
	LogicalHash  string `json:"logical_hash,omitempty"`
}

func (p Preflight) Fingerprint(route string, w ports.WindowEvidence) string {
	w.Fingerprint = ""
	return Digest([]any{PreflightVersion, route, p, w})
}

// TurnReason 保留请求级失败分类，另用统一的轮次终止原因。
func TurnReason(cause string) string {
	if cause == "context_length_exceeded" {
		return "context_overflow"
	}
	return cause
}

func (d Data) RejectionDigest() string {
	if d.Metering != nil {
		return Digest([]any{d.Code, d.Command, d.Attempt, d.Basis, d.Route, d.Metering, d.Window, d.Price, d.Budget, d.Reason})
	}
	if d.Preflight != nil {
		if d.Preflight.Rule != "" {
			return Digest([]any{d.Code, d.Command, d.ClaimSeq, d.Preflight, d.Route, d.Window, d.Price, d.Budget, d.Reason, d.Result})
		}
		return Digest([]any{d.Code, d.Command, d.ClaimSeq, d.Preflight, d.Route, d.Window, d.Price, d.Budget, d.Reason})
	}
	return Digest([]any{"preflight/v1", d.Route, d.Window, d.Price, d.Budget, d.Reason})
}

// ValidRejection 无需正文或分词器，复核失败时的路由、阈值、读数和原因。
func (d Data) ValidRejection() bool {
	if d.Window == nil || d.Budget == nil || d.Price == nil || d.Digest != d.RejectionDigest() ||
		!validHash(d.Window.Fingerprint) || d.Route != "primary" && d.Route != "fallback" {
		return false
	}
	if _, _, ok := Totals(0, 0, *d.Price); !ok {
		return false
	}
	if d.Metering != nil || d.Code == MeteringVersion || d.Reason == "metering_conflict" {
		return d.validConflict()
	}
	w, p := *d.Window, d.Preflight
	if p == nil {
		// 老日志不补造计量，也不按新阈值追认。
		if d.Code != "" {
			return false
		}
	} else {
		if d.Code != PreflightVersion || d.Command == "" || d.Logical != nil || len(d.Wire) != 0 ||
			p.Rule != "" && (p.Stage != "budget" || p.Rule != BudgetRule) || p.Stage != "budget" && d.Result != "" || w.OutputTokens < 1 || w.OutputTokens > 1<<24 ||
			d.Budget.SessionLimit < 1 || d.Budget.TurnLimit < 1 || d.Budget.CostLimit < 0 || !ValidWindowConfig(w.Window, w.OutputTokens) {
			return false
		}
		if p.Stage == "prepare" {
			switch d.Reason {
			case "prepare_failed", "canceled", "budget_exceeded", "transport":
			default:
				return false
			}
			return p.Limit == 0 && p.LogicalBytes > 0 && p.LogicalBytes <= RequestLimit &&
				validHash(p.LogicalHash) && w.Method == ports.TokensUnknown && w.InputTokens == 0 && w.WireBytes == -1 && w.WireHash == "" &&
				w.Fingerprint == p.Fingerprint(d.Route, w)
		}
		if p.Stage == "logical" || p.Stage == "wire" {
			if d.Reason != "context_length_exceeded" || p.Limit != RequestLimit || !validHash(p.LogicalHash) ||
				w.Method != ports.TokensUnknown || w.InputTokens != 0 || w.Fingerprint != p.Fingerprint(d.Route, w) {
				return false
			}
			if p.Stage == "logical" {
				return p.LogicalBytes > p.Limit && w.WireBytes == -1 && w.WireHash == ""
			}
			return p.LogicalBytes > 0 && p.LogicalBytes <= p.Limit && w.WireBytes > p.Limit && validHash(w.WireHash)
		}
		stage := "window"
		if d.Reason == "budget_exceeded" {
			stage = "budget"
		}
		if *p != (Preflight{Stage: stage, Rule: p.Rule}) || w.WireBytes > RequestLimit {
			return false
		}
	}
	if !validHash(w.WireHash) {
		return false
	}
	err := WindowError(w)
	switch d.Reason {
	case "context_length_exceeded":
		return err == ports.ErrModelTooLarge
	case "window_unknown":
		return err == ports.ErrWindowUnknown && (p == nil || w.Method == ports.TokensUnknown && w.InputTokens == 0 && !w.Window.ByteUpperBound)
	case "budget_exceeded":
		if err != nil {
			return false
		}
		result := d.Budget.Refusal(w, *d.Price)
		return result != "" && (d.Result == result || d.Result == "" && (p == nil || p.Rule == "" && result != "metering"))
	}
	return false
}
