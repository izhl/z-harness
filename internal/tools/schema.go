package tools

import (
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/izhl/z-harness/internal/strictjson"
)

// 指定类型的 JSON Schema 子集。未知关键字、错误类型和冲突的界限均在注册时拒绝。
type schema struct {
	kind       string
	properties map[string]*schema
	required   []string
	closed     bool
	items      *schema
	min, max   int
	pattern    *regexp.Regexp
	lower      *big.Rat
	upper      *big.Rat
	enum       map[any]struct{}
}

func compileSchema(raw []byte) (*schema, error) {
	v, ok := strictjson.Parse(raw)
	if !ok {
		return nil, errors.New("malformed or ambiguous tool schema")
	}
	s, ok := compileType(v)
	if !ok || s.kind != "object" {
		return nil, errors.New("expected a supported object schema")
	}
	return s, nil
}

func compileType(v any) (*schema, bool) {
	obj, _ := v.(map[string]any)
	kind, _ := obj["type"].(string)
	switch kind {
	case "object", "array", "string", "number", "integer", "boolean", "null":
	default:
		return nil, false
	}
	s := &schema{kind: kind, max: math.MaxInt}
	for k, val := range obj {
		if k != "enum" && !s.constraint(k, val) {
			return nil, false
		}
	}
	if values, found := obj["enum"]; found && !s.compileEnum(values) {
		return nil, false
	}
	if s.min > s.max || (s.lower != nil && s.upper != nil && s.lower.Cmp(s.upper) > 0) {
		return nil, false
	}
	if s.closed {
		for _, k := range s.required {
			if s.properties[k] == nil {
				return nil, false
			}
		}
	}
	return s, true
}

func (s *schema) constraint(k string, v any) bool {
	var ok bool
	switch k {
	case "type", "title", "description":
		_, ok = v.(string)
	case "properties", "additionalProperties", "required":
		return s.kind == "object" && s.objectConstraint(k, v)
	case "items":
		s.items, ok = compileType(v)
		return s.kind == "array" && ok
	case "minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties":
		return s.sizeConstraint(k, v)
	case "pattern":
		pattern, valid := v.(string)
		if !valid || s.kind != "string" {
			return false
		}
		re, err := regexp.Compile(pattern)
		s.pattern = re
		return err == nil
	case "minimum", "maximum":
		if s.kind != "number" && s.kind != "integer" {
			return false
		}
		if k == "minimum" {
			s.lower, ok = number(v)
		} else {
			s.upper, ok = number(v)
		}
	}
	return ok
}

func (s *schema) objectConstraint(k string, v any) bool {
	switch k {
	case "properties":
		props, ok := v.(map[string]any)
		s.properties = make(map[string]*schema, len(props))
		for name, raw := range props {
			child, valid := compileType(raw)
			if !valid {
				return false
			}
			s.properties[name] = child
		}
		return ok
	case "additionalProperties":
		allow, ok := v.(bool)
		s.closed = !allow
		return ok
	case "required":
		list, ok := v.([]any)
		seen := make(map[string]bool, len(list))
		for _, elem := range list {
			name, valid := elem.(string)
			if !valid || seen[name] {
				return false
			}
			seen[name] = true
			s.required = append(s.required, name)
		}
		return ok
	}
	return false
}

func (s *schema) sizeConstraint(k string, v any) bool {
	if !(s.kind == "string" && k[3:] == "Length" ||
		s.kind == "array" && k[3:] == "Items" ||
		s.kind == "object" && k[3:] == "Properties") {
		return false
	}
	n, ok := number(v)
	if !ok || !n.IsInt() || n.Sign() < 0 || !n.Num().IsInt64() || n.Num().Int64() > math.MaxInt {
		return false
	}
	if k[:3] == "min" {
		s.min = int(n.Num().Int64())
	} else {
		s.max = int(n.Num().Int64())
	}
	return true
}

func (s *schema) compileEnum(v any) bool {
	list, _ := v.([]any)
	if len(list) == 0 || s.kind == "object" || s.kind == "array" {
		return false
	}
	s.enum = make(map[any]struct{}, len(list))
	for _, val := range list {
		key, ok := s.scalar(val)
		if !ok {
			return false
		}
		s.enum[key] = struct{}{}
	}
	return len(s.enum) == len(list)
}

func (s *schema) valid(raw []byte) bool {
	v, ok := strictjson.Parse(raw)
	return ok && s.accepts(v)
}

func (s *schema) accepts(v any) bool {
	switch s.kind {
	case "object":
		obj, ok := v.(map[string]any)
		if !ok || len(obj) < s.min || len(obj) > s.max {
			return false
		}
		for _, name := range s.required {
			if _, ok := obj[name]; !ok {
				return false
			}
		}
		for name, val := range obj {
			child := s.properties[name]
			if child == nil && s.closed || child != nil && !child.accepts(val) {
				return false
			}
		}
		return true
	case "array":
		array, ok := v.([]any)
		if !ok || len(array) < s.min || len(array) > s.max {
			return false
		}
		if s.items != nil {
			for _, val := range array {
				if !s.items.accepts(val) {
					return false
				}
			}
		}
		return true
	}
	key, ok := s.scalar(v)
	if !ok || s.enum == nil {
		return ok
	}
	_, found := s.enum[key]
	return found
}

// 同一数值的不同十进制表示共享一个枚举键，避免浮点舍入改变校验结果。
func (s *schema) scalar(v any) (any, bool) {
	switch s.kind {
	case "string":
		str, ok := v.(string)
		n := utf8.RuneCountInString(str)
		return str, ok && n >= s.min && n <= s.max && (s.pattern == nil || s.pattern.MatchString(str))
	case "boolean":
		b, ok := v.(bool)
		return b, ok
	case "null":
		return nil, v == nil
	case "integer", "number":
		n, ok := number(v)
		if !ok || s.kind == "integer" && !n.IsInt() ||
			s.lower != nil && n.Cmp(s.lower) < 0 || s.upper != nil && n.Cmp(s.upper) > 0 {
			return nil, false
		}
		if s.enum != nil {
			return n.RatString(), true
		}
		return nil, true
	}
	return nil, false
}

// 仅对需要数值比较的字段转为精确有理数。限制指数以阻止短输入触发巨量分配。
func number(v any) (*big.Rat, bool) {
	n, ok := v.(json.Number)
	if !ok || len(n) > 256 {
		return nil, false
	}
	s := n.String()
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exp, err := strconv.Atoi(s[i+1:])
		if err != nil || exp < -1024 || exp > 1024 {
			return nil, false
		}
	}
	return new(big.Rat).SetString(s)
}
