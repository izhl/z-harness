// Package strictjson 拒绝有歧义的 JSON，保留原始数字精度。
package strictjson

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Parse 拒绝重复键、未配对的代理项和过深嵌套。调用方须先限制输入字节数。
func Parse(raw []byte) (any, bool) {
	return parse(raw, false)
}

// ValidFold 按 encoding/json 的结构体字段匹配规则，额外拒绝仅大小写不同的键。
func ValidFold(raw []byte) bool {
	_, ok := parse(raw, true)
	return ok
}

func parse(raw []byte, fold bool) (any, bool) {
	if !utf8.Valid(raw) || !json.Valid(raw) || !validEscapes(raw) {
		return nil, false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return readValue(d, 0, fold)
}

// 调用前已由 json.Valid 确认每个转义序列的长度和十六进制格式。
func validEscapes(raw []byte) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		code, _ := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		i += 4
		if code < 0xd800 || code > 0xdfff {
			continue
		}
		if code >= 0xdc00 || i+6 >= len(raw) || string(raw[i+1:i+3]) != "\\u" {
			return false
		}
		next, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
		if err != nil || next < 0xdc00 || next > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}

func readValue(d *json.Decoder, depth int, fold bool) (any, bool) {
	if depth > 64 {
		return nil, false
	}
	token, err := d.Token()
	if err != nil {
		return nil, false
	}
	switch token {
	case json.Delim('{'):
		obj := make(map[string]any)
		for d.More() {
			key, err := d.Token()
			name, ok := key.(string)
			if err != nil || !ok {
				return nil, false
			}
			if fold {
				name = strings.Map(foldRune, name)
			}
			if _, found := obj[name]; found {
				return nil, false
			}
			v, ok := readValue(d, depth+1, fold)
			if !ok {
				return nil, false
			}
			obj[name] = v
		}
		_, err := d.Token()
		return obj, err == nil
	case json.Delim('['):
		// Preserve [] as distinct from null when the parsed value is encoded.
		array := []any{}
		for d.More() {
			v, ok := readValue(d, depth+1, fold)
			if !ok {
				return nil, false
			}
			array = append(array, v)
		}
		_, err := d.Token()
		return array, err == nil
	}
	return token, true
}

// 使用大小写等价类中的最小码点，覆盖长 s、开尔文符号等非 ASCII 等价字符。
func foldRune(r rune) rune {
	for {
		next := unicode.SimpleFold(r)
		if next <= r {
			return next
		}
		r = next
	}
}
