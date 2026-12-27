package schema_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/schema"
)

func TestCompileAndValidate_BasicAndDefs(t *testing.T) {
	rawSchema := json.RawMessage(`{
		"type": "object",
		"properties": {
			"path": { "type": "string", "minLength": 1 },
			"line": { "type": "integer", "minimum": 1 },
			"filter": { "$ref": "#/$defs/Filter" }
		},
		"required": ["path"],
		"additionalProperties": false,
		"$defs": {
			"Filter": {
				"type": "object",
				"properties": {
					"mode": { "type": "string", "enum": ["exact", "prefix"] }
				},
				"required": ["mode"]
			}
		}
	}`)

	s, err := schema.Compile(rawSchema)
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	validArgs := json.RawMessage(`{"path": "/tmp/a.go", "line": 42, "filter": {"mode": "exact"}}`)
	if err := s.Validate(validArgs); err != nil {
		t.Fatalf("Validate expected nil, got: %v", err)
	}

	// 大整数应保持 integer 精度。
	bigIntArgs := json.RawMessage(`{"path": "/tmp/a.go", "line": 9007199254740993}`)
	if err := s.Validate(bigIntArgs); err != nil {
		t.Fatalf("Validate big integer expected nil, got: %v", err)
	}
}

func TestCompile_RejectsExternalRefAndInvalidSchema(t *testing.T) {
	tests := []struct {
		name       string
		rawSchema  string
		wantErr    error
		wantSubstr string
	}{
		{
			name:      "empty schema",
			rawSchema: "   ",
			wantErr:   schema.ErrEmptySchema,
		},
		{
			name:       "invalid json",
			rawSchema:  `{"type":`,
			wantSubstr: "invalid schema json",
		},
		{
			name:       "http ref",
			rawSchema:  `{"$ref": "https://example.com/common.json"}`,
			wantSubstr: "external $ref loading is disabled",
		},
		{
			name:       "file ref",
			rawSchema:  `{"$ref": "file:///etc/passwd"}`,
			wantSubstr: "external $ref loading is disabled",
		},
		{
			name: "relative external ref without $id",
			rawSchema: `{
				"type": "object",
				"properties": {
					"item": { "$ref": "common.json#/$defs/Item" }
				}
			}`,
			wantSubstr: "external $ref loading is disabled",
		},
		{
			name: "relative external ref with $id",
			rawSchema: `{
				"$id": "https://example.com/schemas/root.json",
				"type": "object",
				"properties": {
					"item": { "$ref": "common.json#/$defs/Item" }
				}
			}`,
			wantSubstr: "external $ref loading is disabled",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := schema.Compile(json.RawMessage(tc.rawSchema))
			if err == nil {
				t.Fatalf("expected Compile error for %s, got nil", tc.name)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("Compile error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantSubstr != "" && !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("Compile error = %q, want substring %q", err.Error(), tc.wantSubstr)
			}
		})
	}
}

func TestValidate_StructuredValidationError(t *testing.T) {
	s, err := schema.Compile(json.RawMessage(`{
		"type": "object",
		"properties": {
			"path": { "type": "string" },
			"line": { "type": "integer", "minimum": 1 }
		},
		"required": ["path"]
	}`))
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	err = s.Validate(json.RawMessage(`{"line": "not-an-int"}`))
	if err == nil {
		t.Fatal("expected validation error, got nil")
	}

	var verr *schema.ValidationError
	if !errors.As(err, &verr) {
		t.Fatalf("expected *schema.ValidationError, got %T: %v", err, err)
	}
	if len(verr.Fields) == 0 {
		t.Fatal("expected at least one FieldError")
	}

	msg := verr.Error()
	if !strings.Contains(msg, "/line") {
		t.Fatalf("expected error message to mention /line, got: %s", msg)
	}
}

func TestValidate_InvalidInputsAndNilSchema(t *testing.T) {
	var nilSchema *schema.Schema
	if err := nilSchema.Validate(json.RawMessage(`{}`)); !errors.Is(err, schema.ErrNilSchema) {
		t.Fatalf("expected ErrNilSchema, got: %v", err)
	}

	s, err := schema.Compile(json.RawMessage(`{"type": "object"}`))
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	for _, bad := range []string{"", "   ", `{"a":`, `{}{}`} {
		if err := s.Validate(json.RawMessage(bad)); err == nil {
			t.Fatalf("expected error for input %q, got nil", bad)
		}
	}
}

func TestValidateAndDecode(t *testing.T) {
	s, err := schema.Compile(json.RawMessage(`{
		"type": "object",
		"properties": {
			"path": { "type": "string" },
			"line": { "type": "integer", "minimum": 1 }
		},
		"required": ["path"]
	}`))
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	type args struct {
		Path string `json:"path"`
		Line int    `json:"line"`
	}

	var okDst args
	if err := s.ValidateAndDecode(json.RawMessage(`{"path": "a.go", "line": 10}`), &okDst); err != nil {
		t.Fatalf("ValidateAndDecode failed: %v", err)
	}
	if okDst.Path != "a.go" || okDst.Line != 10 {
		t.Fatalf("unexpected decoded value: %+v", okDst)
	}

	// 校验失败时不应写入目标结构体。
	var badDst args
	if err := s.ValidateAndDecode(json.RawMessage(`{"path": "a.go", "line": 0}`), &badDst); err == nil {
		t.Fatal("expected ValidateAndDecode error, got nil")
	}
	if badDst.Path != "" {
		t.Fatalf("expected badDst to remain untouched, got: %+v", badDst)
	}

	if err := s.ValidateAndDecode(json.RawMessage(`{"path": "a.go"}`), nil); err == nil {
		t.Fatal("expected error for nil destination, got nil")
	}
}

func TestCompile_RejectsNonObjectRoot(t *testing.T) {
	for _, rawSchema := range []string{"true", "false", "null", "[]", "123", `"string"`} {
		_, err := schema.Compile(json.RawMessage(rawSchema))
		if !errors.Is(err, schema.ErrSchemaNotObject) {
			t.Fatalf("Compile(%s) error = %v, want ErrSchemaNotObject", rawSchema, err)
		}
	}
}

func TestValidate_FormatAssertion(t *testing.T) {
	s, err := schema.Compile(json.RawMessage(`{
		"type": "object",
		"properties": {
			"email": { "type": "string", "format": "email" },
			"start_time": { "type": "string", "format": "date-time" }
		},
		"required": ["email", "start_time"]
	}`))
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	valid := json.RawMessage(`{"email": "dev@example.com", "start_time": "2026-12-10T19:30:00+08:00"}`)
	if err := s.Validate(valid); err != nil {
		t.Fatalf("expected valid format args to pass, got: %v", err)
	}

	invalid := json.RawMessage(`{"email": "not-an-email", "start_time": "yesterday"}`)
	err = s.Validate(invalid)
	if err == nil {
		t.Fatal("expected format validation error, got nil")
	}

	var verr *schema.ValidationError
	if !errors.As(err, &verr) {
		t.Fatalf("expected *schema.ValidationError, got %T: %v", err, err)
	}
	if len(verr.Fields) < 2 {
		t.Fatalf("expected at least 2 field errors, got %d: %+v", len(verr.Fields), verr.Fields)
	}
}

func TestCompileAndValidate_MCPCompatSchemas(t *testing.T) {
	t.Run("anyOf union and nullable fields", func(t *testing.T) {
		s, err := schema.Compile(json.RawMessage(`{
			"type": "object",
			"properties": {
				"target": {
					"anyOf": [
						{ "type": "string", "minLength": 1 },
						{ "type": "integer", "minimum": 1 }
					]
				},
				"cursor": {
					"anyOf": [
						{ "type": "string" },
						{ "type": "null" }
					]
				},
				"limit": {
					"type": ["integer", "null"],
					"minimum": 1
				}
			},
			"required": ["target"]
		}`))
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}

		for _, valid := range []string{
			`{"target": "main", "cursor": null, "limit": 20}`,
			`{"target": 42, "cursor": "next-page", "limit": null}`,
		} {
			if err := s.Validate(json.RawMessage(valid)); err != nil {
				t.Fatalf("Validate(%s) failed: %v", valid, err)
			}
		}

		for _, invalid := range []string{
			`{"target": ""}`,
			`{"target": 0}`,
			`{"target": true}`,
			`{"target": "main", "cursor": 123}`,
			`{"target": "main", "limit": 0}`,
		} {
			if err := s.Validate(json.RawMessage(invalid)); err == nil {
				t.Fatalf("expected Validate(%s) to fail, got nil", invalid)
			}
		}
	})

	t.Run("nested $defs, array item $ref, and draft-07 definitions", func(t *testing.T) {
		s, err := schema.Compile(json.RawMessage(`{
			"type": "object",
			"properties": {
				"filters": {
					"type": "array",
					"items": { "$ref": "#/$defs/FilterRule" }
				},
				"sort": { "$ref": "#/definitions/SortSpec" }
			},
			"required": ["filters"],
			"$defs": {
				"FilterRule": {
					"type": "object",
					"properties": {
						"field": { "type": "string" },
						"op": { "$ref": "#/$defs/Operator" }
					},
					"required": ["field", "op"]
				},
				"Operator": {
					"type": "string",
					"enum": ["eq", "in"]
				}
			},
			"definitions": {
				"SortSpec": {
					"type": "object",
					"properties": {
						"desc": { "type": "boolean" }
					}
				}
			}
		}`))
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}

		if err := s.Validate(json.RawMessage(`{
			"filters": [{"field": "status", "op": "eq"}],
			"sort": {"desc": true}
		}`)); err != nil {
			t.Fatalf("Validate valid nested $defs/definitions failed: %v", err)
		}

		if err := s.Validate(json.RawMessage(`{
			"filters": [{"field": "status", "op": "regex"}]
		}`)); err == nil {
			t.Fatal("expected invalid enum inside nested $ref to fail")
		}
	})
}
