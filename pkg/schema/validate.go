package schema

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// ErrNilSchema 表示在未初始化的 Schema 上执行校验。
var ErrNilSchema = errors.New("schema: nil schema")

// FieldError 表示单个字段路径上的 Schema 校验失败详情。
type FieldError struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

// ValidationError 表示按 JSON Schema 校验失败的结构化错误。
type ValidationError struct {
	Fields []FieldError `json:"fields"`
}

// Error 返回面向模型自纠与日志展示的可读错误文本。
func (e *ValidationError) Error() string {
	if e == nil || len(e.Fields) == 0 {
		return "schema: validation failed"
	}

	var b strings.Builder
	b.WriteString("schema: validation failed: ")
	for i, f := range e.Fields {
		if i > 0 {
			b.WriteString("; ")
		}
		path := f.Path
		if path == "" {
			path = "/"
		}
		b.WriteString(path)
		b.WriteString(": ")
		b.WriteString(f.Message)
	}
	return b.String()
}

// Validate 校验一段不可信的 JSON 参数是否符合当前 Schema。
//
// 若 JSON 语法非法，返回解析错误；若不符合 Schema 约束，返回 *ValidationError。
func (s *Schema) Validate(raw json.RawMessage) error {
	if s == nil || s.compiled == nil {
		return ErrNilSchema
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("schema: empty arguments json")
	}

	instance, err := decodeSingleJSON(bytes.NewReader(trimmed))
	if err != nil {
		return fmt.Errorf("schema: invalid arguments json: %w", err)
	}

	if err := s.compiled.Validate(instance); err != nil {
		var verr *jsonschema.ValidationError
		if errors.As(err, &verr) {
			return convertValidationError(verr)
		}
		return fmt.Errorf("schema: validate failed: %w", err)
	}
	return nil
}

// ValidateAndDecode 先按 Schema 校验参数，校验通过后再反序列化到 dst。
func (s *Schema) ValidateAndDecode(raw json.RawMessage, dst any) error {
	if dst == nil {
		return errors.New("schema: decode destination is nil")
	}
	if err := s.Validate(raw); err != nil {
		return err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("schema: decode arguments failed: %w", err)
	}
	return nil
}

func convertValidationError(verr *jsonschema.ValidationError) *ValidationError {
	basic := verr.BasicOutput()
	fields := make([]FieldError, 0, len(basic.Errors))

	for _, unit := range basic.Errors {
		if unit.Error == nil {
			continue
		}
		msg := strings.TrimSpace(unit.Error.String())
		if msg == "" {
			continue
		}
		path := unit.InstanceLocation
		if path == "" {
			path = "/"
		}
		fields = append(fields, FieldError{
			Path:    path,
			Message: msg,
		})
	}

	if len(fields) == 0 {
		fields = append(fields, FieldError{
			Path:    "/",
			Message: strings.TrimSpace(verr.Error()),
		})
	}
	return &ValidationError{Fields: fields}
}
