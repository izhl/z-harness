// Package event 定义持久事件的载荷。逻辑请求和原始传输字节分开记录。
package event

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/izhl/z-harness/api/ports"
)

const (
	CorrectionCode    = "correct-truncated/v1"
	ToolArgsTruncated = "TOOL_ARGS_TRUNCATED"
)

type Data struct {
	Task            *TaskConfig           `json:"task,omitempty"`
	Decision        *ports.TaskDecision   `json:"decision,omitempty"`
	Deadline        int64                 `json:"deadline_ns,omitempty"`
	Auto            *AutoPolicy           `json:"auto_policy,omitempty"`
	TextKeep        int                   `json:"text_keep,omitempty"`
	Review          *ports.BudgetReview   `json:"budget_review,omitempty"`
	Metering        *Metering             `json:"metering,omitempty"`
	Variance        *Variance             `json:"variance,omitempty"`
	Preflight       *Preflight            `json:"preflight,omitempty"`
	Budget          *Budget               `json:"budget,omitempty"`
	Fork            *ports.ForkOrigin     `json:"fork,omitempty"`
	Edit            *Compaction           `json:"compaction,omitempty"`
	View            *ViewEvidence         `json:"context_evidence,omitempty"`
	Window          *ports.WindowEvidence `json:"window,omitempty"`
	RecoveryToken   string                `json:"recovery_token,omitempty"`
	Basis           string                `json:"basis,omitempty"`
	Source          string                `json:"source,omitempty"`
	Untrusted       bool                  `json:"untrusted,omitempty"`
	ToolVersions    map[string]string     `json:"tool_versions,omitempty"`
	TriggerID       string                `json:"trigger_id,omitempty"`
	FullResult      string                `json:"full_result,omitempty"`
	Comparable      bool                  `json:"comparable,omitempty"`
	Extension       string                `json:"extension,omitempty"`
	Input           *ports.InboxEntry     `json:"input,omitempty"`
	ClaimSeq        ports.EventSeq        `json:"claim_seq,omitempty"`
	Policy          *ports.OutputSnapshot `json:"policy,omitempty"`
	Route           string                `json:"route,omitempty"`
	Price           *ports.Price          `json:"price,omitempty"`
	Cost            int64                 `json:"cost,omitempty"`
	Elapsed         int64                 `json:"elapsed_ns,omitempty"`
	CredentialRef   string                `json:"credential_ref,omitempty"`
	Retry           bool                  `json:"retry,omitempty"`
	Feedback        *ports.Feedback       `json:"feedback,omitempty"`
	Reason          string                `json:"reason,omitempty"`
	Code            string                `json:"code,omitempty"`
	CallID          string                `json:"call_id,omitempty"`
	Verification    *ports.Verification   `json:"verification,omitempty"`
	Subject         string                `json:"subject,omitempty"`
	Binding         string                `json:"binding,omitempty"`
	Command         ports.CommandID       `json:"command,omitempty"`
	Digest          string                `json:"digest,omitempty"`
	Step            int                   `json:"step,omitempty"`
	Attempt         ports.AttemptID       `json:"attempt,omitempty"`
	Message         *ports.Message        `json:"message,omitempty"`
	Call            *ports.ToolCall       `json:"call,omitempty"`
	Reference       string                `json:"reference,omitempty"`
	Effect          ports.EffectClass     `json:"effect,omitempty"`
	Approval        *ports.Approval       `json:"approval,omitempty"`
	Result          string                `json:"result,omitempty"`
	Status          ports.Status          `json:"status,omitempty"`
	Tokens          int64                 `json:"tokens,omitempty"`
	Usage           *ports.Usage          `json:"usage,omitempty"`
	Estimated       bool                  `json:"estimated,omitempty"`
	Logical         *ports.ModelRequest   `json:"logical,omitempty"`
	Wire            []byte                `json:"wire,omitempty"`
	ProposalVersion *uint64               `json:"proposal_version,omitempty"`
}

func Hash(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func Digest(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return Hash(b)
}

// New 的所有外来 JSON 在进入事件构造前校验。无效负载交给提交边界拒绝。
func New(kind string, d Data) ports.SessionEvent {
	payload, err := json.Marshal(d)
	if err != nil {
		return ports.SessionEvent{Type: kind}
	}
	return ports.SessionEvent{Type: kind, Payload: payload}
}
