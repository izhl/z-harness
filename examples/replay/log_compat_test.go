//go:build linux || darwin

package main

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

//go:embed testdata/v1.json
var historyV1 []byte

type fixture struct {
	Origin        string                 `json:"origin"`
	FormatVersion int                    `json:"format_version"`
	Projection    ports.ReplayView       `json:"projection"`
	Batches       []ports.CommittedBatch `json:"batches"`
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func legacy(t *testing.T) fixture {
	t.Helper()
	const checksum = "9bb543233df2d6b68b150200337a3e3171e8a971d45dbd0946f2adc62a62d56a"
	if fmt.Sprintf("%x", sha256.Sum256(historyV1)) != checksum {
		t.Fatal("unexpected change to historical fixture")
	}
	var sample fixture
	check(t, json.Unmarshal(historyV1, &sample))
	if sample.FormatVersion != 1 || sample.Origin != "df7c914f2a65f4c899c188cf63084ae4acd14fcb" {
		t.Fatal("wrong history version")
	}
	return sample
}

// 旧版字段和物理边界在这里独立编码。测试不借用当前写入器生成期望结果，
// 每次只为临时目录生成密钥与随机 nonce，保留历史事件和批次摘要。
func restore(t *testing.T, batches []ports.CommittedBatch, torn bool) string {
	t.Helper()
	dir := t.TempDir()
	config := options(dir)
	base := filepath.Join(config.DataDir, "sessions", string(tenant), string(session))
	keyPath := filepath.Join(config.KeyDir, string(tenant), string(session)+".key")
	check(t, os.MkdirAll(filepath.Dir(base), 0700))
	check(t, os.MkdirAll(filepath.Dir(keyPath), 0700))
	key := make([]byte, 32)
	rand.Read(key)
	check(t, os.WriteFile(keyPath, key, 0600))
	block, err := aes.NewCipher(key)
	check(t, err)
	aead, err := cipher.NewGCMWithRandomNonce(block)
	check(t, err)
	last := batches[len(batches)-1].Events[0].LeaseEpoch
	epoch := binary.BigEndian.AppendUint64(nil, uint64(last))
	check(t, os.WriteFile(base+".epoch", aead.Seal(nil, nil, epoch, []byte("epoch/v1:demo/replay")), 0600))
	var log bytes.Buffer
	for _, batch := range batches {
		writeLegacyBatch(t, &log, aead, batch)
	}
	if torn {
		log.WriteString(`{"t":"batch","batch_id":"partial`)
	}
	check(t, os.WriteFile(base+".jsonl", log.Bytes(), 0600))
	return dir
}

func writeLegacyBatch(t *testing.T, log *bytes.Buffer, aead cipher.AEAD, batch ports.CommittedBatch) {
	t.Helper()
	fields := fmt.Sprintf(`"batch_id":%q,"count":%d,"first_seq":%d,"last_seq":%d`, batch.BatchID, batch.EventCount, batch.FirstSeq, batch.LastSeq)
	header := `{"t":"batch",` + fields + "}"
	fmt.Fprintln(log, header)
	for index, event := range batch.Events {
		plain, err := json.Marshal(event)
		check(t, err)
		aad := fmt.Appendf(nil, "event/v1:demo/replay:%s:%d", header, index)
		encrypted, err := json.Marshal(aead.Seal(nil, nil, plain, aad))
		check(t, err)
		fmt.Fprintf(log, "{\"t\":\"event\",\"batch_index\":%d,\"encrypted\":%s}\n", index, encrypted)
	}
	fmt.Fprintf(log, "{\"t\":\"commit\",%s,\"hash\":%q}\n", fields, batch.BatchHash)
}

func logPath(dir string) string {
	return filepath.Join(options(dir).DataDir, "sessions", string(tenant), string(session)+".jsonl")
}

func readBytes(t *testing.T, path string) []byte {
	t.Helper()
	content, err := os.ReadFile(path)
	check(t, err)
	return content
}

func equalView(t *testing.T, actual, expected ports.ReplayView) {
	t.Helper()
	got, err := json.Marshal(actual)
	check(t, err)
	want, err := json.Marshal(expected)
	check(t, err)
	if !bytes.Equal(got, want) {
		t.Fatalf("projection differs\n%s\n%s", got, want)
	}
}

// 冻结历史版本的提交边界、摘要与完整输出。每个合法批尾均可只读重建。
func TestReplayCompatibility(t *testing.T) {
	old := legacy(t)
	var seq ports.EventSeq
	var epoch ports.LeaseEpoch
	for i, batch := range old.Batches {
		check(t, ports.ValidateBatch(batch, tenant, session, seq, epoch))
		seq, epoch = batch.LastSeq, batch.Events[0].LeaseEpoch
		dir := restore(t, old.Batches[:i+1], true)
		before := readBytes(t, logPath(dir))
		view, err := replay(t.Context(), dir)
		check(t, err)
		again, err := replay(t.Context(), dir)
		check(t, err)
		equalView(t, again, view)
		if view.LastSeq != seq || !bytes.Equal(before, readBytes(t, logPath(dir))) {
			t.Fatalf("replay modified or skipped history through seq=%d", seq)
		}
		if i == len(old.Batches)-1 {
			equalView(t, view, old.Projection)
		}
	}
}

// 恢复已完成回合、在途模型、开放工具调用和已记录的工具结果，不重复派发。
func TestResumeCompatibility(t *testing.T) {
	old := legacy(t)
	for _, tc := range []struct {
		end    int
		status ports.Status
		result string
	}{
		{5, ports.Interrupted, ""},
		{6, ports.Interrupted, "not_dispatched"},
		{8, ports.Interrupted, "outcome_unknown"},
		{9, ports.Interrupted, "蓝色"},
		{15, ports.Completed, "蓝色"},
	} {
		t.Run(fmt.Sprint(old.Batches[tc.end-1].LastSeq), func(t *testing.T) {
			dir := restore(t, old.Batches[:tc.end], false)
			prefix := readBytes(t, logPath(dir))
			var probe sample
			first := resume(t, dir, &probe)
			if first.Status != tc.status || first.Receipts[command].Status != tc.status {
				t.Fatalf("status=%s receipt=%s", first.Status, first.Receipts[command].Status)
			}
			if tc.result != "" && (len(first.Messages) < 3 || first.Messages[2].Content != tc.result || first.Messages[2].ToolCallID != "color-1") {
				t.Fatal("missing or incorrect tool result")
			}
			second := resume(t, dir, &probe)
			first.LastSeq += 2 // 仅续写一对租约事件。
			equalView(t, second, first)
			if probe.sent.Load() != 0 || probe.executed.Load() != 0 || !bytes.HasPrefix(readBytes(t, logPath(dir)), prefix) {
				t.Fatal("migration changed history or invoked an adapter")
			}
		})
	}
}

func resume(t *testing.T, dir string, probe *sample) ports.ReplayView {
	t.Helper()
	ctx := t.Context()
	runtime, err := probe.writer(dir)
	check(t, err)
	handle, err := runtime.Resume(ctx, tenant, session)
	check(t, err)
	receipt, err := handle.Inject(ctx, command, ports.InboxEntry{Text: input})
	check(t, err)
	check(t, handle.Dispose(ctx))
	check(t, runtime.Close(ctx))
	view, err := replay(ctx, dir)
	check(t, err)
	if receipt != view.Receipts[command] {
		t.Fatal("duplicate changed the recorded receipt")
	}
	return view
}

// 带有效加密、批次摘要和撕裂尾部的未知事件也必须在任何修复或租约变更前拒绝。
func TestRejectIncompatibleHistory(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ports.EventEnvelope)
		want   error
	}{
		{"required-event", func(e *ports.EventEnvelope) { e.Type = "future/required" }, ports.ErrUnknownEvent},
		{"unknown-format", func(e *ports.EventEnvelope) { e.FormatVersion++ }, ports.ErrCorrupt},
		{"payload-hash", func(e *ports.EventEnvelope) { e.PayloadHash = "invalid" }, ports.ErrCorrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := legacy(t)
			batch := &old.Batches[6]
			tc.change(&batch.Events[0])
			hash, err := ports.BatchDigest(*batch)
			check(t, err)
			batch.BatchHash = hash
			dir := restore(t, old.Batches, true)
			before := fingerprint(t, dir)
			if _, err := replay(t.Context(), dir); !errors.Is(err, tc.want) {
				t.Fatalf("replay: %v, want %v", err, tc.want)
			}
			var probe sample
			runtime, err := probe.writer(dir)
			check(t, err)
			if _, err := runtime.Resume(t.Context(), tenant, session); !errors.Is(err, tc.want) {
				t.Fatalf("resume: %v, want %v", err, tc.want)
			}
			check(t, runtime.Close(t.Context()))
			if before != fingerprint(t, dir) || probe.sent.Load() != 0 || probe.executed.Load() != 0 {
				t.Fatal("failed preflight modified files or invoked adapters")
			}
		})
	}
}

func fingerprint(t *testing.T, dir string) string {
	t.Helper()
	sum := sha256.New()
	check(t, filepath.Walk(dir, func(path string, meta os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		fmt.Fprintf(sum, "%s %s %d\n", path, meta.Mode(), meta.ModTime().UnixNano())
		if !meta.IsDir() {
			sum.Write(readBytes(t, path))
		}
		return nil
	}))
	return string(sum.Sum(nil))
}
