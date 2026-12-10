package schema_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/schema"
)

func TestParsePartial_EmptyAndComplete(t *testing.T) {
	for _, raw := range []string{"", "   \n\t "} {
		v, err := schema.ParsePartial(raw)
		if err != nil || v != nil {
			t.Fatalf("ParsePartial(%q) = (%v, %v), want (nil, nil)", raw, v, err)
		}
		obj, err := schema.ParsePartialObject(raw)
		if err != nil || obj != nil {
			t.Fatalf("ParsePartialObject(%q) = (%v, %v), want (nil, nil)", raw, obj, err)
		}
	}

	obj, err := schema.ParsePartialObject(`{"path": "/tmp/a.go", "line": 12}`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if obj["path"] != "/tmp/a.go" || obj["line"] != json.Number("12") {
		t.Fatalf("unexpected parsed object: %#v", obj)
	}
}

func TestParsePartial_TruncatedStringsAndEscapes(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want map[string]any
	}{
		{
			name: "unclosed string value",
			raw:  `{"path": "/tmp/a.go", "content": "package main\nfunc`,
			want: map[string]any{
				"path":    "/tmp/a.go",
				"content": "package main\nfunc",
			},
		},
		{
			name: "trailing backslash in string",
			raw:  `{"content": "hello\`,
			want: map[string]any{"content": "hello"},
		},
		{
			name: "trailing incomplete unicode escape",
			raw:  `{"content": "hello\u12`,
			want: map[string]any{"content": "hello"},
		},
		{
			name: "escaped quote inside string",
			raw:  `{"content": "say \"hi`,
			want: map[string]any{"content": `say "hi`},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := schema.ParsePartialObject(tc.raw)
			if err != nil {
				t.Fatalf("ParsePartialObject(%q) unexpected error: %v", tc.raw, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("ParsePartialObject(%q) = %#v, want %#v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestParsePartial_IncompleteKeysNestedAndLiterals(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want map[string]any
	}{
		{
			name: "incomplete key after comma",
			raw:  `{"path": "a.go", "con`,
			want: map[string]any{"path": "a.go"},
		},
		{
			name: "key without colon",
			raw:  `{"path": "a.go", "content"`,
			want: map[string]any{"path": "a.go"},
		},
		{
			name: "key with colon but no value",
			raw:  `{"path": "a.go", "content": `,
			want: map[string]any{"path": "a.go"},
		},
		{
			name: "only incomplete key",
			raw:  `{"con`,
			want: map[string]any{},
		},
		{
			name: "only key with colon",
			raw:  `{"content":`,
			want: map[string]any{},
		},
		{
			name: "trailing comma",
			raw:  `{"path": "a.go",`,
			want: map[string]any{"path": "a.go"},
		},
		{
			name: "nested array and object",
			raw:  `{"items": [{"name": "x"}, {"name": "y`,
			want: map[string]any{
				"items": []any{
					map[string]any{"name": "x"},
					map[string]any{"name": "y"},
				},
			},
		},
		{
			name: "incomplete boolean true",
			raw:  `{"ok": tr`,
			want: map[string]any{"ok": true},
		},
		{
			name: "incomplete boolean false",
			raw:  `{"ok": fals`,
			want: map[string]any{"ok": false},
		},
		{
			name: "incomplete null",
			raw:  `{"val": nu`,
			want: map[string]any{"val": nil},
		},
		{
			name: "incomplete number decimal",
			raw:  `{"n": 12.`,
			want: map[string]any{"n": json.Number("12")},
		},
		{
			name: "incomplete number exponent",
			raw:  `{"n": 12e-`,
			want: map[string]any{"n": json.Number("12")},
		},
		{
			name: "lone minus after colon",
			raw:  `{"a": 1, "b": -`,
			want: map[string]any{"a": json.Number("1")},
		},
		{
			name: "lone minus in array",
			raw:  `{"arr": [1, -`,
			want: map[string]any{"arr": []any{json.Number("1")}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := schema.ParsePartialObject(tc.raw)
			if err != nil {
				t.Fatalf("ParsePartialObject(%q) unexpected error: %v", tc.raw, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("ParsePartialObject(%q) = %#v, want %#v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestParsePartial_SyntaxErrorsAndNonObjectRoot(t *testing.T) {
	for _, bad := range []string{
		`{123: 1}`,
		`{"a": tx}`,
		`{"a": 1}}`,
		`[1, 2]]`,
		`{"a": "\u12xz"}`,
		`{"a": 1 "b"`,
		`{"a": 1 "b": 2`,
	} {
		if _, err := schema.ParsePartial(bad); err == nil {
			t.Fatalf("ParsePartial(%q) expected error, got nil", bad)
		}
	}

	if _, err := schema.ParsePartialObject(`[1, 2`); !errors.Is(err, schema.ErrNotObject) {
		t.Fatalf("expected ErrNotObject, got: %v", err)
	}
}
