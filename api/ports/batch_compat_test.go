package ports

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// 格式 1 保留大整数、字段顺序和嵌套的业务时间。空白及标准 JSON 转义可规范化。
func TestPayloadDigestCompatibility(t *testing.T) {
	const original = `{"id":9007199254740993,"audit":{"deadline":"<1>"}}`
	want, err := PayloadDigest(json.RawMessage(original))
	if err != nil {
		t.Fatal(err)
	}
	same, err := PayloadDigest(json.RawMessage(` { "id": 9007199254740993, "audit" : {"deadline":"\u003c1\u003e"} } `))
	if err != nil || same != want {
		t.Fatalf("canonical digest %s, want %s: %v", same, want, err)
	}
	for _, changed := range []string{
		`{"id":9007199254740992,"audit":{"deadline":"<1>"}}`,
		`{"id":9007199254740993,"audit":{"deadline":"<2>"}}`,
		`{"audit":{"deadline":"<1>"},"id":9007199254740993}`,
	} {
		if hash, err := PayloadDigest(json.RawMessage(changed)); err != nil || hash == want {
			t.Fatalf("lost semantic bytes: %v", err)
		}
	}
	for _, invalid := range []json.RawMessage{nil, {}, []byte("{"), {'"', 0xff, '"'}} {
		if _, err := PayloadDigest(invalid); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("invalid input returned %v", err)
		}
	}
}

// 完整事件在 JSON 往返后保留原始标识、纳秒、序号和租约。重新计算批次摘要不能掩盖无效字段。
func TestEnvelopeCompatibility(t *testing.T) {
	payload := json.RawMessage(`{"subject":"demo"}`)
	hash, err := PayloadDigest(payload)
	if err != nil {
		t.Fatal(err)
	}
	event := EventEnvelope{
		FormatVersion: 1, EventID: "one", TenantID: "demo", SessionID: "sample",
		Seq: 1, LeaseEpoch: 3, Type: "session/created", Actor: ActorRef{Kind: "writer", ID: "demo"},
		OccurredAt: time.Unix(0, 1).UTC(), TraceID: "trace", Payload: payload, PayloadHash: hash,
	}
	batch := CommittedBatch{BatchID: "batch", FirstSeq: 1, LastSeq: 1, EventCount: 1, Events: []EventEnvelope{event}}
	batch.BatchHash, err = BatchDigest(batch)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := json.Marshal(batch)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"event_id":"one"`, `"seq":1`, `"lease_epoch":3`, `"occurred_at":"1970-01-01T00:00:00.000000001Z"`, `"trace_id":"trace"`} {
		if !bytes.Contains(wire, []byte(field)) {
			t.Fatalf("missing %s", field)
		}
	}
	var clone CommittedBatch
	if err := json.Unmarshal(wire, &clone); err != nil {
		t.Fatal(err)
	}
	if err := ValidateBatch(clone, "demo", "sample", 0, 1); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*EventEnvelope){
		func(e *EventEnvelope) { e.Actor.ID = "" },
		func(e *EventEnvelope) { e.OccurredAt = time.Time{} },
		func(e *EventEnvelope) { e.EventID = "" },
		func(e *EventEnvelope) { e.LeaseEpoch = 0 },
		func(e *EventEnvelope) { e.Payload = json.RawMessage(`{}`) },
	} {
		clone.Events[0] = event
		mutate(&clone.Events[0])
		clone.BatchHash, err = BatchDigest(clone)
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateBatch(clone, "demo", "sample", 0, 0); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("accepted invalid header: %v", err)
		}
	}
}
