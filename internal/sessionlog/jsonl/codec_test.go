package jsonl

import (
	"bytes"
	"encoding/json"
	"testing"
)

// 与旧版的解码、字段核对、重新编码逐字节对照。空密文一律不能被打开。
func TestRecordCanonicalEncoding(t *testing.T) {
	compare := func(raw []byte, index int) {
		t.Helper()
		var rec record
		err := json.Unmarshal(raw, &rec)
		canonical, marshalErr := json.Marshal(rec)
		valid := err == nil && marshalErr == nil && bytes.Equal(raw, canonical) &&
			rec.Tag == "event" && rec.Index == index && len(rec.Encrypted) > 0
		got, err := decodeRecord(raw, index)
		if (err == nil) != valid || valid && !bytes.Equal(got, rec.Encrypted) {
			t.Fatalf("v1 record mismatch index=%d length=%d valid=%t err=%v", index, len(raw), valid, err)
		}
	}
	for _, n := range []int{1, 2, 3, 17, 65535} {
		rec := record{Tag: "event", Index: n, Encrypted: bytes.Repeat([]byte{0xff}, n)}
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		compare(raw, n)
		compare(raw, n+1)
		if n > 32 {
			continue
		}
		for i, old := range raw {
			for _, change := range []byte{' ', '\r', '\n', '=', 'A', '+', 0, 0xff} {
				raw[i] = change
				compare(raw, n)
			}
			raw[i] = old
		}
	}
	for _, body := range []string{"AA==", "AB==", "AAB=", "A\rA==", "AA==\n", "AA", "", `\u0041A==`, `AA==","encrypted":"AA==`} {
		compare([]byte(`{"t":"event","batch_index":0,"encrypted":"`+body+`"}`), 0)
	}
}
