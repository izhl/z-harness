package jsonl

import (
	"bufio"
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

const (
	formatVersion  = 1
	maxLineBytes   = 32 << 20
	maxBatchEvents = 65536
)

type boundary struct {
	Tag   string         `json:"t"`
	ID    ports.BatchID  `json:"batch_id"`
	Count int            `json:"count"`
	First ports.EventSeq `json:"first_seq"`
	Last  ports.EventSeq `json:"last_seq"`
	Hash  string         `json:"hash,omitempty"`
}

type record struct {
	Tag       string `json:"t"`
	Index     int    `json:"batch_index"`
	Encrypted []byte `json:"encrypted"`
}

type stream struct {
	tenant ports.TenantID
	id     ports.SessionID
	aead   cipher.AEAD
}

// 每条密文绑定会话、批次边界和批内位置，跨会话及批次搬移都会失败。
func (s stream) aad(header []byte, index int) []byte {
	return fmt.Appendf(nil, "event/v1:%s/%s:%s:%d", s.tenant, s.id, header, index)
}

func (head boundary) batch() ports.CommittedBatch {
	return ports.CommittedBatch{
		BatchID: head.ID, FirstSeq: head.First, LastSeq: head.Last,
		EventCount: head.Count, BatchHash: head.Hash,
	}
}

func (s stream) encode(ctx context.Context, owner string, at time.Time, req ports.AtomicCommit) ([]byte, error) {
	n := len(req.Events)
	last := req.ExpectedSeq + ports.EventSeq(n)
	if n == 0 || n > maxBatchEvents || last <= req.ExpectedSeq {
		return nil, errors.New("invalid batch size")
	}
	head := boundary{
		Tag: "batch", ID: ports.BatchID(rand.Text()), Count: n,
		First: req.ExpectedSeq + 1, Last: last,
	}
	header, err := json.Marshal(head)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	out.Write(header)
	out.WriteByte('\n')
	batch := head.batch()
	for i, e := range req.Events {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if e.Type == "" || !utf8.ValidString(e.Type) {
			return nil, errors.New("invalid event")
		}
		if e.Type == "session/lease-released" && (!req.Release || i != n-1) {
			return nil, errors.New("lease release requires an atomic commit")
		}
		if e.Payload == nil {
			e.Payload = json.RawMessage("null")
		}
		payloadHash, err := ports.PayloadDigest(e.Payload)
		if err != nil {
			return nil, errors.New("invalid event payload")
		}
		env := ports.EventEnvelope{
			FormatVersion: formatVersion, EventID: rand.Text(), TenantID: s.tenant,
			SessionID: s.id, Seq: head.First + ports.EventSeq(i), LeaseEpoch: req.Epoch,
			Type: e.Type, OccurredAt: at.UTC(), Actor: ports.ActorRef{Kind: "writer", ID: owner},
			Payload: e.Payload, PayloadHash: payloadHash,
		}
		plain, err := json.Marshal(env)
		if err != nil {
			return nil, err
		}
		batch.Events = append(batch.Events, env)
		sealed := s.aead.Seal(nil, nil, plain, s.aad(header, i))
		line, err := json.Marshal(record{Tag: "event", Index: i, Encrypted: sealed})
		if err != nil {
			return nil, err
		}
		if len(line) >= maxLineBytes {
			return nil, errors.New("encrypted event too large")
		}
		out.Write(line)
		out.WriteByte('\n')
	}
	head.Tag = "commit"
	head.Hash, err = ports.BatchDigest(batch)
	if err != nil {
		return nil, err
	}
	if err := json.NewEncoder(&out).Encode(head); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

type snapshot struct {
	seq     ports.EventSeq
	epoch   ports.LeaseEpoch
	end     int64 // 最后一次完整提交的字节偏移量
	batches []ports.CommittedBatch
}

// scan 只忽略末尾未闭合的批次。完整行损坏时拒绝开放写权，避免吞掉后续有效批次。
func (s stream) scan(ctx context.Context, input io.Reader, retain bool) (snapshot, error) {
	return s.scanTo(ctx, input, retain, 0)
}

func (s stream) scanTo(ctx context.Context, input io.Reader, retain bool, through ports.EventSeq) (snapshot, error) {
	var snap snapshot
	// 完整扫描减少大记录的 Read 调用。固定截点仍用小缓冲，限制前缀预读。
	size := 4096
	if through == 0 {
		size = 64 << 10
	}
	r := bufio.NewReaderSize(input, size)
	for {
		batch, n, err := s.decode(ctx, r, snap.seq, snap.epoch)
		if err == io.EOF && through != 0 {
			return snapshot{}, ports.ErrInvalidCursor
		}
		if err == io.EOF && snap.seq != 0 {
			return snap, nil
		}
		if err == io.EOF {
			return snapshot{}, ports.ErrCorrupt
		}
		if err != nil {
			return snapshot{}, err
		}
		snap.seq, snap.epoch = batch.LastSeq, batch.Events[0].LeaseEpoch
		snap.end += n
		if retain {
			snap.batches = append(snap.batches, batch)
		}
		if through != 0 && snap.seq >= through {
			if snap.seq != through {
				return snapshot{}, ports.ErrInvalidCursor
			}
			return snap, nil
		}
	}
}

// rawLine 只接受换行符结束的记录，限制损坏文件中未分隔数据的内存用量。
func rawLine(r *bufio.Reader, n *int64) ([]byte, error) {
	var data []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(data)+len(frag) > maxLineBytes {
			return nil, ports.ErrCorrupt
		}
		data = append(data, frag...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			return nil, err
		}
		break
	}
	*n += int64(len(data))
	return data[:len(data)-1], nil
}

func line(r *bufio.Reader, n *int64, dest any) ([]byte, error) {
	data, err := rawLine(r, n)
	if err != nil {
		return nil, err
	}
	if json.Unmarshal(data, dest) != nil {
		return nil, ports.ErrCorrupt
	}
	// 拒绝额外或重复字段，确保摘要使用唯一编码。
	canonical, err := json.Marshal(dest)
	if err != nil || !bytes.Equal(canonical, data) {
		return nil, ports.ErrCorrupt
	}
	return data, nil
}

func (s stream) decode(ctx context.Context, r *bufio.Reader, after ports.EventSeq, epoch ports.LeaseEpoch) (batch ports.CommittedBatch, n int64, err error) {
	var head boundary
	header, err := line(r, &n, &head)
	if err != nil {
		return batch, n, err
	}
	if head.Tag != "batch" || head.Hash != "" || head.ID == "" ||
		head.Count < 1 || head.Count > maxBatchEvents || head.First != after+1 ||
		head.Last <= after || head.Last != after+ports.EventSeq(head.Count) {
		return batch, n, ports.ErrCorrupt
	}
	batch = head.batch()
	for i := 0; i < head.Count; i++ {
		if err := ctx.Err(); err != nil {
			return batch, n, err
		}
		wire, err := rawLine(r, &n)
		if err != nil {
			return batch, n, err
		}
		encrypted, err := decodeRecord(wire, i)
		if err != nil {
			return batch, n, err
		}
		plain, err := s.aead.Open(nil, nil, encrypted, s.aad(header, i))
		if err != nil {
			return batch, n, ports.ErrCorrupt
		}
		var e ports.EventEnvelope
		if json.Unmarshal(plain, &e) != nil {
			return batch, n, ports.ErrCorrupt
		}
		// 格式 1 不允许静默吞掉重复字段或新版外层字段。
		canonical, err := json.Marshal(e)
		if err != nil || !bytes.Equal(canonical, plain) {
			return batch, n, ports.ErrCorrupt
		}
		batch.Events = append(batch.Events, e)
	}
	var tail boundary
	if _, err := line(r, &n, &tail); err != nil {
		return batch, n, err
	}
	head.Tag, head.Hash = "commit", tail.Hash
	if head != tail {
		return batch, n, ports.ErrCorrupt
	}
	batch.BatchHash = tail.Hash
	return batch, n, ports.ValidateBatch(batch, s.tenant, s.id, after, epoch)
}

// 格式 1 的 event 外壳只接受编码器产生的固定字段、顺序和标准 Base64。
// Strict 仍会跳过 CR/LF，必须显式拒绝。批界和解密后事件继续完整校验。
var recordEncoding = base64.StdEncoding.Strict()

func decodeRecord(data []byte, index int) ([]byte, error) {
	head := strconv.AppendInt([]byte(`{"t":"event","batch_index":`), int64(index), 10)
	body, ok := bytes.CutPrefix(data, append(head, `,"encrypted":"`...))
	if !ok {
		return nil, ports.ErrCorrupt
	}
	body, ok = bytes.CutSuffix(body, []byte(`"}`))
	if !ok || len(body) == 0 || bytes.ContainsAny(body, "\r\n") {
		return nil, ports.ErrCorrupt
	}
	encrypted, err := recordEncoding.AppendDecode(nil, body)
	if err != nil {
		return nil, ports.ErrCorrupt
	}
	return encrypted, nil
}
