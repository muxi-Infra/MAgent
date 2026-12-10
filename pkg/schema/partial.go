package schema

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"unicode"
)

// ErrNotObject 表示流式解析的顶层 JSON 值不是对象。
var ErrNotObject = errors.New("schema: partial json root is not an object")

// ParsePartial 尽力解析流式输出的不完整 JSON 字符串。
//
// 当输入为空或仅包含空白字符时返回 (nil, nil)。
// 当输入为未闭合的合法 JSON 前缀时，会尽可能补全缺失的引号与闭合括号，
// 并保留已到达的半截字段值（例如未闭合的字符串）；
// 当输入包含无法修复的语法错误时返回 error。
func ParsePartial(raw string) (any, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}

	// 完整合法 JSON 直接走标准解析，避免额外扫描开销。
	if val, err := decodeSingleJSON(strings.NewReader(trimmed)); err == nil {
		return val, nil
	}

	repaired, err := repairPartialJSON(trimmed)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(repaired) == "" {
		return nil, nil
	}
	return decodeSingleJSON(strings.NewReader(repaired))
}

// ParsePartialObject 是 ParsePartial 的便捷封装，要求顶层值为 JSON 对象。
// 当输入为空或仅包含空白字符时返回 (nil, nil)。
func ParsePartialObject(raw string) (map[string]any, error) {
	val, err := ParsePartial(raw)
	if err != nil || val == nil {
		return nil, err
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: got %T", ErrNotObject, val)
	}
	return obj, nil
}

type containerKind uint8

const (
	containerObject containerKind = iota
	containerArray
)

// objPhase 表示 JSON 对象内部的语法阶段，用于识别缺少逗号/冒号等损坏语法。
type objPhase uint8

const (
	objExpectKeyOrEnd objPhase = iota
	objInKey
	objExpectColon
	objExpectValue
	objInValue
	objExpectComma
)

type containerFrame struct {
	kind containerKind
	// lastCommaIdx 记录当前容器内最近一个顶层逗号在输出缓冲中的位置，
	// 用于在末尾出现未完成的 key 或 key: 时安全回退。
	lastCommaIdx int
	// bodyStartIdx 记录当前容器左括号之后的起始位置。
	bodyStartIdx int
	phase        objPhase
}

// repairPartialJSON 通过单遍扫描将未闭合的 JSON 前缀修复为可解析的 JSON 文本。
func repairPartialJSON(raw string) (string, error) {
	var out bytes.Buffer
	out.Grow(len(raw) + 16)

	var stack []containerFrame
	inString := false
	escaped := false
	unicodeEscRemaining := 0
	stringStartIdx := -1

	for i := 0; i < len(raw); i++ {
		ch := raw[i]

		if inString {
			if unicodeEscRemaining > 0 {
				if isHexDigit(ch) {
					out.WriteByte(ch)
					unicodeEscRemaining--
					continue
				}
				return "", fmt.Errorf("schema: invalid unicode escape at offset %d", i)
			}

			if escaped {
				escaped = false
				if ch == 'u' {
					unicodeEscRemaining = 4
				}
				out.WriteByte(ch)
				continue
			}

			if ch == '\\' {
				escaped = true
				out.WriteByte(ch)
				continue
			}

			if ch == '"' {
				inString = false
				out.WriteByte(ch)
				if len(stack) > 0 && stack[len(stack)-1].kind == containerObject {
					top := &stack[len(stack)-1]
					switch top.phase {
					case objInKey:
						top.phase = objExpectColon
					case objExpectValue:
						top.phase = objExpectComma
					}
				}
				continue
			}

			out.WriteByte(ch)
			continue
		}

		// 非字符串状态
		if unicode.IsSpace(rune(ch)) {
			if len(stack) > 0 && stack[len(stack)-1].kind == containerObject && stack[len(stack)-1].phase == objInValue {
				stack[len(stack)-1].phase = objExpectComma
			}
			out.WriteByte(ch)
			continue
		}

		if len(stack) > 0 && stack[len(stack)-1].kind == containerObject {
			if err := advanceObjectState(&stack[len(stack)-1], ch, i); err != nil {
				return "", err
			}
		}

		switch ch {
		case '{':
			out.WriteByte(ch)
			stack = append(stack, containerFrame{
				kind:         containerObject,
				lastCommaIdx: -1,
				bodyStartIdx: out.Len(),
				phase:        objExpectKeyOrEnd,
			})
		case '[':
			out.WriteByte(ch)
			stack = append(stack, containerFrame{
				kind:         containerArray,
				lastCommaIdx: -1,
				bodyStartIdx: out.Len(),
			})
		case '}':
			if len(stack) == 0 || stack[len(stack)-1].kind != containerObject {
				return "", fmt.Errorf("schema: unexpected '}' at offset %d", i)
			}
			out.WriteByte(ch)
			stack = stack[:len(stack)-1]
		case ']':
			if len(stack) == 0 || stack[len(stack)-1].kind != containerArray {
				return "", fmt.Errorf("schema: unexpected ']' at offset %d", i)
			}
			out.WriteByte(ch)
			stack = stack[:len(stack)-1]
		case '"':
			inString = true
			stringStartIdx = out.Len()
			out.WriteByte(ch)
		case ',':
			if len(stack) > 0 {
				stack[len(stack)-1].lastCommaIdx = out.Len()
			}
			out.WriteByte(ch)
		default:
			out.WriteByte(ch)
		}
	}

	// 收尾阶段：先处理未闭合字符串及其尾部残缺转义。
	if inString {
		buf := out.Bytes()
		if unicodeEscRemaining > 0 {
			writtenHex := 4 - unicodeEscRemaining
			trimLen := 2 + writtenHex // "\u" + 已写 hex 位数
			if len(buf) >= trimLen {
				out.Truncate(len(buf) - trimLen)
			}
		} else if escaped && len(buf) > 0 {
			out.Truncate(len(buf) - 1)
		}
		out.WriteByte('"')

		// 若未闭合的字符串是对象 key（尚未到冒号），则丢弃该不完整成员。
		if len(stack) > 0 {
			top := &stack[len(stack)-1]
			if top.kind == containerObject && top.phase == objInKey {
				truncateIncompleteObjectMember(&out, top, stringStartIdx)
				top.phase = objExpectKeyOrEnd
			} else if top.kind == containerObject && top.phase == objExpectValue {
				top.phase = objExpectComma
			}
		}
	} else {
		// 非字符串尾部：先补全或裁剪残缺的字面量/数字/孤立负号，再处理未完成对象成员。
		trimTrailingPartialTokenAndComma(&out)
	}

	// 从内到外依次闭合所有未闭合的容器。
	for len(stack) > 0 {
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if top.kind == containerObject {
			if top.phase == objExpectColon || ((top.phase == objExpectValue || top.phase == objInValue) && onlyWhitespaceAfterColon(out.Bytes(), &top)) {
				truncateIncompleteObjectMember(&out, &top, out.Len())
			}
		}
		trimTrailingComma(&out)

		if top.kind == containerObject {
			out.WriteByte('}')
		} else {
			out.WriteByte(']')
		}
	}

	return out.String(), nil
}

// advanceObjectState 在对象内部根据当前字符推进语法状态，拒绝明显的语法损坏。
func advanceObjectState(top *containerFrame, ch byte, offset int) error {
	switch top.phase {
	case objExpectKeyOrEnd:
		switch ch {
		case '"':
			top.phase = objInKey
		case '}':
			// 由外层 switch 弹出栈帧
		default:
			return fmt.Errorf("schema: expected object key or '}' at offset %d", offset)
		}
	case objExpectColon:
		if ch != ':' {
			return fmt.Errorf("schema: expected ':' after object key at offset %d", offset)
		}
		top.phase = objExpectValue
	case objExpectValue:
		switch ch {
		case '"':
			// 字符串闭合后由外层切换为 objExpectComma
		case '{', '[':
			// 子容器闭合后回到本对象等待 ',' 或 '}'
			top.phase = objExpectComma
		case ',', '}', ']', ':':
			return fmt.Errorf("schema: expected value after ':' at offset %d", offset)
		default:
			top.phase = objInValue
		}
	case objInValue:
		switch ch {
		case ',':
			top.phase = objExpectKeyOrEnd
		case '}':
			// 由外层 switch 弹出栈帧
		case '"', '{', '[', ']', ':':
			return fmt.Errorf("schema: unexpected %q in object value at offset %d", ch, offset)
		}
	case objExpectComma:
		switch ch {
		case ',':
			top.phase = objExpectKeyOrEnd
		case '}':
			// 由外层 switch 弹出栈帧
		default:
			return fmt.Errorf("schema: expected ',' or '}' at offset %d", offset)
		}
	}
	return nil
}

func onlyWhitespaceAfterColon(buf []byte, top *containerFrame) bool {
	start := top.bodyStartIdx
	if top.lastCommaIdx >= 0 {
		start = top.lastCommaIdx + 1
	}
	for i := len(buf) - 1; i >= start; i-- {
		if buf[i] == ':' {
			for j := i + 1; j < len(buf); j++ {
				if !unicode.IsSpace(rune(buf[j])) {
					return false
				}
			}
			return true
		}
	}
	return false
}

func truncateIncompleteObjectMember(out *bytes.Buffer, top *containerFrame, fallbackIdx int) {
	if top.lastCommaIdx >= 0 {
		out.Truncate(top.lastCommaIdx)
		top.lastCommaIdx = -1
		return
	}
	if top.bodyStartIdx >= 0 && top.bodyStartIdx <= out.Len() {
		out.Truncate(top.bodyStartIdx)
		return
	}
	if fallbackIdx >= 0 && fallbackIdx <= out.Len() {
		out.Truncate(fallbackIdx)
	}
}

func trimmedEnd(b []byte) int {
	end := len(b)
	for end > 0 && unicode.IsSpace(rune(b[end-1])) {
		end--
	}
	return end
}

func trimTrailingComma(out *bytes.Buffer) {
	b := out.Bytes()
	end := trimmedEnd(b)
	if end > 0 && b[end-1] == ',' {
		out.Truncate(end - 1)
	}
}

func trimTrailingPartialTokenAndComma(out *bytes.Buffer) {
	trimTrailingComma(out)

	b := out.Bytes()
	end := trimmedEnd(b)
	if end == 0 {
		return
	}

	// 找到最后一个 token 的起点（受限于空白、结构分隔符）。
	start := end
	for start > 0 {
		c := b[start-1]
		if unicode.IsSpace(rune(c)) || c == ':' || c == ',' || c == '[' || c == '{' {
			break
		}
		start--
	}
	if start == end {
		return
	}

	tok := string(b[start:end])
	switch {
	case tok == "t" || tok == "tr" || tok == "tru":
		out.Truncate(start)
		out.WriteString("true")
	case tok == "f" || tok == "fa" || tok == "fal" || tok == "fals":
		out.Truncate(start)
		out.WriteString("false")
	case tok == "n" || tok == "nu" || tok == "nul":
		out.Truncate(start)
		out.WriteString("null")
	case tok == "-":
		// 孤立负号视为尚未到达完整数值，丢弃后交由外层容器清理逗号或悬空 key。
		out.Truncate(start)
	case isIncompleteNumber(tok):
		fixed := repairIncompleteNumber(tok)
		if fixed != "" {
			out.Truncate(start)
			out.WriteString(fixed)
		}
	}
}

func isIncompleteNumber(tok string) bool {
	if tok == "" {
		return false
	}
	last := tok[len(tok)-1]
	if last != '-' && last != '+' && last != '.' && last != 'e' && last != 'E' {
		return false
	}
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		if (c < '0' || c > '9') && c != '-' && c != '+' && c != '.' && c != 'e' && c != 'E' {
			return false
		}
	}
	return true
}

func repairIncompleteNumber(tok string) string {
	trimmed := strings.TrimRight(tok, "+-eE.")
	if trimmed == "" || trimmed == "-" {
		return ""
	}
	return trimmed
}

func isHexDigit(ch byte) bool {
	return (ch >= '0' && ch <= '9') ||
		(ch >= 'a' && ch <= 'f') ||
		(ch >= 'A' && ch <= 'F')
}
