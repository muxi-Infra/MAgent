package store

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func allSampleEntries(t *testing.T) []Entry {
	t.Helper()
	ts := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := func(id string) BaseEntry {
		return BaseEntry{ID: EntryID(id), ParentID: "root", Timestamp: ts}
	}

	return []Entry{
		&MessageEntry{
			BaseEntry: base("e-msg"),
			Role:      "user",
			Payload:   json.RawMessage(`{"role":"user","content":[{"type":"text","text":"hello"}]}`),
		},
		&CompactionEntry{
			BaseEntry:        base("e-compact"),
			Summary:          "summary text",
			FirstKeptEntryID: "e-msg",
			TokensBefore:     1200,
			System: ai.SystemState{
				Sections: []ai.PromptSection{{Name: "s1", Text: "sec1"}, {Name: "s2", Text: "sec2"}},
				Tools: []ai.Tool{{
					Name:        "read_file",
					Description: "read",
					Parameters:  json.RawMessage(`{"type":"object"}`),
				}},
			},
			Usage:   &ai.Usage{Input: 100, Output: 50, Total: 150},
			Details: json.RawMessage(`{"reason":"auto"}`),
		},
		&BranchSummaryEntry{
			BaseEntry: base("e-branch"),
			FromID:    "e-old",
			Summary:   "branch summary",
			Usage:     &ai.Usage{Input: 10, Output: 20, Total: 30},
			Details:   json.RawMessage(`{"k":"v"}`),
		},
		&CustomMessageEntry{
			BaseEntry:  base("e-custom-msg"),
			CustomType: "notice",
			Content:    []ai.Content{ai.TextContent{Text: "custom content"}},
			Display:    true,
			Details:    json.RawMessage(`{"level":"info"}`),
		},
		&ModelChangeEntry{
			BaseEntry: base("e-model"),
			Provider:  "openai",
			ModelID:   "gpt-4o",
			Snapshot: &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       "gpt-4o",
					Provider: "openai",
					Headers:  map[string]string{"X-Test": "1"},
					Input:    []ai.Modality{ai.ModalityText},
				},
			},
		},
		&ThinkingLevelChangeEntry{
			BaseEntry: base("e-think"),
			Level:     ai.ThinkingHigh,
		},
		&SessionInfoEntry{
			BaseEntry: base("e-info"),
			Name:      "demo session",
		},
		&LabelEntry{
			BaseEntry: base("e-label"),
			TargetID:  "e-msg",
			Label:     "checkpoint",
		},
		&CustomEntry{
			BaseEntry:  base("e-custom"),
			CustomType: "ext_state",
			Data:       json.RawMessage(`{"step":3}`),
		},
	}
}

func TestEntryCodecRoundTripAllTypes(t *testing.T) {
	samples := allSampleEntries(t)
	if len(samples) != len(knownEntryTypes()) {
		t.Fatalf("sample count = %d, knownEntryTypes = %d", len(samples), len(knownEntryTypes()))
	}

	for _, orig := range samples {
		data, err := MarshalEntry(orig)
		if err != nil {
			t.Fatalf("MarshalEntry(%s) error = %v", orig.Type(), err)
		}

		var probe struct {
			Type EntryType `json:"type"`
		}
		if err := json.Unmarshal(data, &probe); err != nil {
			t.Fatalf("probe unmarshal(%s) error = %v", orig.Type(), err)
		}
		if probe.Type != orig.Type() {
			t.Fatalf("wire type = %q, want %q", probe.Type, orig.Type())
		}

		got, err := UnmarshalEntry(orig.Type(), data)
		if err != nil {
			t.Fatalf("UnmarshalEntry(%s) error = %v", orig.Type(), err)
		}
		if !reflect.DeepEqual(got, orig) {
			t.Fatalf("round-trip mismatch for %s:\ngot:  %#v\nwant: %#v", orig.Type(), got, orig)
		}
	}
}

func TestCloneEntryIsolation(t *testing.T) {
	samples := allSampleEntries(t)
	for _, orig := range samples {
		cloned := CloneEntry(orig)
		if !reflect.DeepEqual(cloned, orig) {
			t.Fatalf("CloneEntry(%s) mismatch", orig.Type())
		}
		// 篡改克隆后的可变字段，确保原条目不受影响
		switch v := cloned.(type) {
		case *MessageEntry:
			v.Payload[0] = 'X'
			if orig.(*MessageEntry).Payload[0] == 'X' {
				t.Fatal("MessageEntry.Payload aliased")
			}
		case *CompactionEntry:
			v.System.Sections[0].Text = "mutated"
			v.System.Tools[0].Parameters[0] = 'X'
			v.Usage.Input = 9999
			v.Details[0] = 'X'
			o := orig.(*CompactionEntry)
			if o.System.Sections[0].Text == "mutated" || o.System.Tools[0].Parameters[0] == 'X' || o.Usage.Input == 9999 || o.Details[0] == 'X' {
				t.Fatal("CompactionEntry mutated original")
			}
		case *BranchSummaryEntry:
			v.Usage.Input = 9999
			v.Details[0] = 'X'
			o := orig.(*BranchSummaryEntry)
			if o.Usage.Input == 9999 || o.Details[0] == 'X' {
				t.Fatal("BranchSummaryEntry mutated original")
			}
		case *CustomMessageEntry:
			v.Details[0] = 'X'
			v.Content[0] = ai.TextContent{Text: "mutated"}
			o := orig.(*CustomMessageEntry)
			if o.Details[0] == 'X' || o.Content[0].(ai.TextContent).Text == "mutated" {
				t.Fatal("CustomMessageEntry mutated original")
			}
		case *ModelChangeEntry:
			v.Snapshot.Headers["X-Test"] = "mutated"
			if orig.(*ModelChangeEntry).Snapshot.Headers["X-Test"] == "mutated" {
				t.Fatal("ModelChangeEntry.Snapshot mutated original")
			}
		case *CustomEntry:
			v.Data[0] = 'X'
			if orig.(*CustomEntry).Data[0] == 'X' {
				t.Fatal("CustomEntry.Data aliased")
			}
		}
	}
}

func TestMarshalUnmarshalErrors(t *testing.T) {
	if _, err := MarshalEntry(nil); err == nil {
		t.Fatal("expected error for nil entry")
	}
	if _, err := UnmarshalEntry(EntryType("nonexistent"), []byte(`{}`)); err == nil {
		t.Fatal("expected error for unknown entry type")
	}
	if CloneEntry(nil) != nil {
		t.Fatal("expected nil for CloneEntry(nil)")
	}
	if SetBase(nil, BaseEntry{}) {
		t.Fatal("expected false for SetBase(nil)")
	}
}

func TestAllDeclaredEntryTypesRegistered(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "store.go", nil, 0)
	if err != nil {
		t.Fatalf("parse store.go failed: %v", err)
	}

	var declared []EntryType
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			typIdent, ok := vs.Type.(*ast.Ident)
			if !ok || typIdent.Name != "EntryType" {
				continue
			}
			for i, valExpr := range vs.Values {
				lit, ok := valExpr.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				unquoted, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatalf("unquote %s failed: %v", vs.Names[i].Name, err)
				}
				declared = append(declared, EntryType(unquoted))
			}
		}
	}

	if len(declared) == 0 {
		t.Fatal("no EntryType constants found in store.go")
	}
	if len(declared) != len(knownEntryTypes()) {
		t.Fatalf("declared EntryType count = %d, registered = %d", len(declared), len(knownEntryTypes()))
	}
	for _, typ := range declared {
		if _, ok := entryCodecs[typ]; !ok {
			t.Fatalf("EntryType %q declared in store.go is missing from entryCodecs", typ)
		}
	}
}
