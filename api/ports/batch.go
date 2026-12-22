package ports

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"unicode/utf8"
)

// PayloadDigest 返回格式 1 的载荷摘要。保留字段顺序与数字字面量，
// 只按 encoding/json 的 RawMessage 编码规则压缩空白和转义。
func PayloadDigest(payload json.RawMessage) (string, error) {
	if !utf8.Valid(payload) || len(payload) == 0 {
		return "", ErrCorrupt
	}
	canonical, err := json.Marshal(payload)
	if err != nil {
		return "", ErrCorrupt
	}
	sum := sha256.Sum256(canonical)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// BatchDigest 对格式 1 批头和所有完整事件计算摘要，每条记录以 LF 结束。
// 先为每个事件设置 PayloadHash，再计算批次摘要。此函数不校验相邻批次。
func BatchDigest(batch CommittedBatch) (string, error) {
	head := struct {
		Tag   string   `json:"t"`
		ID    BatchID  `json:"batch_id"`
		Count int      `json:"count"`
		First EventSeq `json:"first_seq"`
		Last  EventSeq `json:"last_seq"`
	}{"batch", batch.BatchID, batch.EventCount, batch.FirstSeq, batch.LastSeq}
	sum := sha256.New()
	encoder := json.NewEncoder(sum)
	if err := encoder.Encode(head); err != nil {
		return "", ErrCorrupt
	}
	for i := range batch.Events {
		if err := encoder.Encode(&batch.Events[i]); err != nil {
			return "", ErrCorrupt
		}
	}
	return "sha256:" + hex.EncodeToString(sum.Sum(nil)), nil
}

// ValidateBatch 验证一个完整批次及其与上一批的衔接。after 和 epoch
// 分别是上一批末尾的序号、租约代次，首次从头读取时均为零。
// 事件词汇、业务组合与跨批身份唯一性由消费方按会话验证。
func ValidateBatch(batch CommittedBatch, tenant TenantID, id SessionID, after EventSeq, epoch LeaseEpoch) error {
	if batch.BatchID == "" || !utf8.ValidString(string(batch.BatchID)) ||
		batch.EventCount < 1 || batch.EventCount != len(batch.Events) ||
		batch.FirstSeq != after+1 || batch.LastSeq <= after || batch.LastSeq != after+EventSeq(batch.EventCount) {
		return ErrCorrupt
	}
	seen := make(map[string]struct{}, len(batch.Events))
	for i, event := range batch.Events {
		if event.TenantID != tenant {
			return ErrTenantMismatch
		}
		_, offset := event.OccurredAt.Zone()
		_, duplicate := seen[event.EventID]
		if tenant == "" || id == "" || event.SessionID != id || event.FormatVersion != 1 ||
			event.Seq != batch.FirstSeq+EventSeq(i) || event.LeaseEpoch == 0 ||
			event.LeaseEpoch < epoch || (i > 0 && event.LeaseEpoch != epoch) ||
			event.OccurredAt.IsZero() || offset != 0 || duplicate || !validEnvelopeText(event) {
			return ErrCorrupt
		}
		payloadHash, err := PayloadDigest(event.Payload)
		if err != nil || payloadHash != event.PayloadHash {
			return ErrCorrupt
		}
		seen[event.EventID] = struct{}{}
		epoch = event.LeaseEpoch
	}
	hash, err := BatchDigest(batch)
	if err != nil || hash != batch.BatchHash {
		return ErrCorrupt
	}
	return nil
}

func validEnvelopeText(event EventEnvelope) bool {
	for _, value := range []string{string(event.TenantID), string(event.SessionID), event.EventID, event.Type, event.Actor.Kind, event.Actor.ID} {
		if value == "" || !utf8.ValidString(value) {
			return false
		}
	}
	return utf8.ValidString(event.TraceID)
}
