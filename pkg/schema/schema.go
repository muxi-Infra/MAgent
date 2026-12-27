package schema

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// 使用层次化虚拟 URI 作为根资源地址，确保未声明 $id 时的相对路径外部 $ref
// 也能解析为独立外部资源并统一由 rejectExternalLoader 拦截，而非静默回退到根文档。
const rootSchemaResourceURL = "magent://schema/root.json"

// ErrEmptySchema 表示传入的 JSON Schema 为空。
var ErrEmptySchema = errors.New("schema: empty json schema")

// ErrSchemaNotObject 表示传入的 JSON Schema 根节点不是 JSON 对象。
var ErrSchemaNotObject = errors.New("schema: root schema must be a json object")

// Schema 表示已编译的 JSON Schema 校验器，可并发安全复用。
type Schema struct {
	compiled *jsonschema.Schema
}

// rejectExternalLoader 禁用所有外部 URL/文件引用加载，保证编译过程纯内存离线运行。
type rejectExternalLoader struct{}

func (rejectExternalLoader) Load(url string) (any, error) {
	return nil, fmt.Errorf("schema: external $ref loading is disabled (%s)", url)
}

// Compile 编译一段 JSON Schema。
//
// 仅支持自包含的 Schema（含文档内部 #/$defs/...、#/definitions/... 本地引用），
// 显式拒绝任何外部 HTTP/HTTPS 或文件系统 $ref 加载。
func Compile(raw json.RawMessage) (*Schema, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, ErrEmptySchema
	}

	doc, err := decodeSingleJSON(bytes.NewReader(trimmed))
	if err != nil {
		return nil, fmt.Errorf("schema: invalid schema json: %w", err)
	}
	if _, ok := doc.(map[string]any); !ok {
		return nil, ErrSchemaNotObject
	}

	compiler := jsonschema.NewCompiler()
	// 显式开启 format 断言，确保 email、date-time 等格式约束在校验阶段生效。
	compiler.AssertFormat()
	compiler.UseLoader(rejectExternalLoader{})
	if err := compiler.AddResource(rootSchemaResourceURL, doc); err != nil {
		return nil, fmt.Errorf("schema: add resource failed: %w", err)
	}

	compiled, err := compiler.Compile(rootSchemaResourceURL)
	if err != nil {
		return nil, fmt.Errorf("schema: compile failed: %w", err)
	}

	return &Schema{compiled: compiled}, nil
}

// decodeSingleJSON 使用 UseNumber 解析单个 JSON 值，并拒绝尾随垃圾数据。
func decodeSingleJSON(r io.Reader) (any, error) {
	dec := json.NewDecoder(r)
	dec.UseNumber()

	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New("unexpected trailing data")
	}
	return doc, nil
}
