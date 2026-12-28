package arch_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/runtime/tools"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/memory"
)

type integrationS3 struct {
	mu          sync.Mutex
	bucket      string
	objects     map[string][]byte
	putCalls    atomic.Int32
	getCalls    atomic.Int32
	deleteCalls atomic.Int32
}

func (s *integrationS3) object(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.objects[key]
	if !ok {
		return nil, false
	}
	return bytes.Clone(v), true
}

func (s *integrationS3) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.objects))
	for k := range s.objects {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func newIntegrationS3Server(t *testing.T, bucket string) (*integrationS3, *httptest.Server) {
	t.Helper()
	s := &integrationS3{bucket: bucket, objects: make(map[string][]byte)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/")
		if path != bucket && !strings.HasPrefix(path, bucket+"/") {
			http.Error(w, "bucket mismatch", http.StatusNotFound)
			return
		}
		key := strings.TrimPrefix(path, bucket)
		key = strings.TrimPrefix(key, "/")

		switch {
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			prefix := r.URL.Query().Get("prefix")
			s.mu.Lock()
			var keys []string
			for k := range s.objects {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			s.mu.Unlock()
			sort.Strings(keys)
			var buf bytes.Buffer
			buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
			fmt.Fprintf(&buf, `<Name>%s</Name><Prefix>%s</Prefix><IsTruncated>false</IsTruncated>`, bucket, prefix)
			for _, k := range keys {
				fmt.Fprintf(&buf, `<Contents><Key>%s</Key></Contents>`, k)
			}
			buf.WriteString(`</ListBucketResult>`)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write(buf.Bytes())

		case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
			raw, _ := io.ReadAll(r.Body)
			sum := md5.Sum(raw)
			if r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(sum[:]) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			var req struct {
				Objects []struct {
					Key string `xml:"Key"`
				} `xml:"Object"`
			}
			_ = xml.Unmarshal(raw, &req)
			s.deleteCalls.Add(1)
			var delBuf bytes.Buffer
			delBuf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
			s.mu.Lock()
			for _, obj := range req.Objects {
				delete(s.objects, obj.Key)
				fmt.Fprintf(&delBuf, `<Deleted><Key>%s</Key></Deleted>`, obj.Key)
			}
			s.mu.Unlock()
			delBuf.WriteString(`</DeleteResult>`)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write(delBuf.Bytes())

		case r.Method == http.MethodPut:
			data, _ := io.ReadAll(r.Body)
			s.putCalls.Add(1)
			s.mu.Lock()
			s.objects[key] = data
			s.mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet:
			s.getCalls.Add(1)
			s.mu.Lock()
			data, ok := s.objects[key]
			s.mu.Unlock()
			if !ok {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
		}
	}))
	t.Cleanup(srv.Close)
	return s, srv
}

type stubWorkspace struct {
	mu    sync.Mutex
	files map[string][]byte
}

func (w *stubWorkspace) Exec(context.Context, runtime.ExecRequest) (runtime.ExecResult, error) {
	return runtime.ExecResult{}, nil
}
func (w *stubWorkspace) ReadFile(_ context.Context, path string) ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return bytes.Clone(w.files[path]), nil
}
func (w *stubWorkspace) WriteFile(_ context.Context, path string, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.files == nil {
		w.files = make(map[string][]byte)
	}
	w.files[path] = bytes.Clone(data)
	return nil
}
func (w *stubWorkspace) Close() error { return nil }

type stubWorkspaceProvider struct{ ws *stubWorkspace }

func (p *stubWorkspaceProvider) Open(context.Context, runtime.WorkspaceOpenRequest) (runtime.Workspace, error) {
	return p.ws, nil
}

type bigOutputTool struct{ payload string }

func (t *bigOutputTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "dump_logs",
		Description: "Return large diagnostic logs.",
		Parameters:  json.RawMessage(`{"type":"object","properties":{}}`),
	}
}
func (t *bigOutputTool) Execute(context.Context, agent.ToolCall, func(agent.PartialResult)) (agent.ToolResult, error) {
	return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: t.payload}}}, nil
}

type scriptedProvider struct {
	id      ai.ProviderID
	models  []*ai.Model
	mu      sync.Mutex
	replies []*ai.AssistantMessage
	idx     int
}

func (p *scriptedProvider) ID() ai.ProviderID          { return p.id }
func (p *scriptedProvider) Name() string               { return string(p.id) }
func (p *scriptedProvider) BaseURL() string            { return "" }
func (p *scriptedProvider) Headers() map[string]string { return nil }
func (p *scriptedProvider) ChatModels() []*ai.Model    { return p.models }

func (p *scriptedProvider) Stream(_ *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	p.mu.Lock()
	msg := p.replies[p.idx]
	p.idx++
	p.mu.Unlock()
	stream, sink := ai.NewAssistantMessageEventStream()
	go func() {
		defer sink.Close()
		sink.Done(msg)
	}()
	return stream
}

func (p *scriptedProvider) StreamSimple(m *ai.Model, req ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return p.Stream(m, req, opts)
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	return raw
}

// TestOSSOffloadRuntimeSessionIntegration 验证 OSS OffloadRepo 与 runtime/session L0 卸载、
// read_offload/grep_offload/stage_offload 工具调用、跨租户防越权及会话清理的全链路闭环。
func TestOSSOffloadRuntimeSessionIntegration(t *testing.T) {
	ctx := context.Background()
	s3Store, srv := newIntegrationS3Server(t, "magent-test")

	ossCfg := config.OSSConfig{
		Endpoint:        srv.URL,
		Bucket:          "magent-test",
		Region:          "cn-east-1",
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
		Prefix:          "offload",
		Timeout:         10 * time.Second,
	}
	repo, err := storage.NewOSSOffloadRepo(ossCfg, srv.Client())
	if err != nil {
		t.Fatalf("NewOSSOffloadRepo failed: %v", err)
	}

	// 预置另一租户的敏感卸载对象，验证提示词注入无法跨租户读取。
	victimRef, err := repo.ForSession("app-victim", "sess-victim").Save(ctx, "sess-victim", "secret_call", "TOP_SECRET_DATA")
	if err != nil {
		t.Fatalf("seed victim offload failed: %v", err)
	}

	// 构造带脚本化模型的 Runtime，验证 L0 自动卸载 -> read/grep/stage -> 跨租户拒绝。
	payload := "header-line\n" + strings.Repeat("noise line\n", 40) + "NEEDLE_TOKEN=42\n"
	expectedRef := "app-a/sess-a/call_dump_1"
	model := &ai.Model{BaseModel: ai.BaseModel{Provider: "mock", ID: "m1"}, ContextWindow: 128000, MaxTokens: 4096}
	provider := &scriptedProvider{
		id:     "mock",
		models: []*ai.Model{model},
		replies: []*ai.AssistantMessage{
			{
				Provider: "mock", Model: "m1", StopReason: ai.StopReasonToolUse,
				Content: []ai.Content{ai.ToolCall{ID: "call_dump_1", Name: "dump_logs", Arguments: json.RawMessage(`{}`)}},
			},
			{
				Provider: "mock", Model: "m1", StopReason: ai.StopReasonToolUse,
				Content: []ai.Content{
					ai.ToolCall{ID: "call_read", Name: tools.ReadOffloadToolName, Arguments: mustJSON(t, map[string]any{"ref": expectedRef, "offset": 1, "limit": 2})},
					ai.ToolCall{ID: "call_grep", Name: tools.GrepOffloadToolName, Arguments: mustJSON(t, map[string]any{"ref": expectedRef, "pattern": "NEEDLE_TOKEN"})},
					ai.ToolCall{ID: "call_stage", Name: tools.StageOffloadToolName, Arguments: mustJSON(t, map[string]any{"ref": expectedRef, "dest_path": "/workspace/logs.txt"})},
					ai.ToolCall{ID: "call_steal", Name: tools.ReadOffloadToolName, Arguments: mustJSON(t, map[string]any{"ref": victimRef})},
				},
			},
			{
				Provider: "mock", Model: "m1", StopReason: ai.StopReasonStop,
				Content: []ai.Content{ai.TextContent{Text: "done"}},
			},
		},
	}

	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}})
	if err := models.Register(model); err != nil {
		t.Fatalf("models.Register failed: %v", err)
	}

	ws := &stubWorkspace{}
	rt, err := runtime.New(runtime.Config{
		Models:            models,
		Tools:             []agent.Tool{&bigOutputTool{payload: payload}},
		WorkspaceProvider: &stubWorkspaceProvider{ws: ws},
		OffloadStore:      repo.ForSession("app-a", ""), // 模拟 registry 自省占位
		Profiles: []runtime.AgentProfile{
			{Name: "ops", Provider: "mock", Model: "m1", Tools: []string{"dump_logs"}, Sandbox: true},
		},
	})
	if err != nil {
		t.Fatalf("runtime.New failed: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	// Runtime.ProfileTools 应暴露 read_offload / grep_offload / stage_offload。
	ptools, ok := rt.ProfileTools("ops")
	if !ok {
		t.Fatal("ProfileTools(ops) missing")
	}
	toolNames := make(map[string]bool)
	for _, tl := range ptools {
		toolNames[tl.Declaration().Name] = true
	}
	for _, want := range []string{tools.ReadOffloadToolName, tools.GrepOffloadToolName, tools.StageOffloadToolName} {
		if !toolNames[want] {
			t.Fatalf("expected built-in tool %q in ProfileTools", want)
		}
	}

	st, err := memory.New(store.SessionHeader{Version: store.CurrentVersion, ID: "sess-a", CreatedAt: time.Now(), Profile: "ops"})
	if err != nil {
		t.Fatalf("memory.New failed: %v", err)
	}
	sess, err := rt.OpenSession(ctx, st, "ops", func(o *session.Options) {
		o.Context = &session.ContextPolicy{
			OffloadStore:          repo.ForSession("app-a", "sess-a"),
			OffloadThresholdChars: 100,
		}
	})
	if err != nil {
		t.Fatalf("OpenSession failed: %v", err)
	}

	toolResults := make(map[string]agent.ToolResult)
	settled := make(chan *session.RunError, 1)
	unsub := sess.Subscribe(func(_ context.Context, ev session.Event) {
		switch e := ev.(type) {
		case session.ToolExecutionEnd:
			toolResults[e.ToolCallID] = e.Result
		case session.AgentSettled:
			settled <- e.Err
		}
	})
	defer unsub()

	if _, err := sess.Prompt(ctx, session.Input{Text: "check logs"}); err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if runErr := <-settled; runErr != nil {
		t.Fatalf("unexpected runErr: %v", runErr)
	}
	_ = sess.Close(ctx)

	// 1. 原始工具结果已被卸载为纯逻辑键，未暴露 OSS URL 或物理 prefix。
	dumpText := toolResults["call_dump_1"].Content[0].(ai.TextContent).Text
	if !strings.Contains(dumpText, expectedRef) || strings.Contains(dumpText, srv.URL) || strings.Contains(dumpText, "offload/") {
		t.Fatalf("offload notice leaked physical location or missed logical ref:\n%s", dumpText)
	}
	// 2. 同会话 read_offload / grep_offload / stage_offload 均成功。
	if toolResults["call_read"].IsError || !strings.Contains(toolResults["call_read"].Content[0].(ai.TextContent).Text, "header-line") {
		t.Fatalf("read_offload failed: %+v", toolResults["call_read"])
	}
	if toolResults["call_grep"].IsError || !strings.Contains(toolResults["call_grep"].Content[0].(ai.TextContent).Text, "NEEDLE_TOKEN=42") {
		t.Fatalf("grep_offload failed: %+v", toolResults["call_grep"])
	}
	if toolResults["call_stage"].IsError || string(ws.files["/workspace/logs.txt"]) != payload {
		t.Fatalf("stage_offload failed: result=%+v staged=%q", toolResults["call_stage"], string(ws.files["/workspace/logs.txt"]))
	}
	// 3. 跨租户窃取请求必须被拒绝为错误结果，绝不返回受害者数据。
	stealRes := toolResults["call_steal"]
	stealText := stealRes.Content[0].(ai.TextContent).Text
	if !stealRes.IsError || strings.Contains(stealText, "TOP_SECRET_DATA") {
		t.Fatalf("cross-tenant read_offload was not blocked: %+v", stealRes)
	}

	// 4. DeleteSession 仅清理 app-a/sess-a 对象，不影响 app-victim/sess-victim。
	if err := repo.DeleteSession(ctx, "app-a", "sess-a"); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	if _, err := repo.ForSession("app-a", "sess-a").(session.OffloadRawReader).ReadRaw(ctx, expectedRef); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expected app-a object deleted, got %v", err)
	}
	if got, err := repo.ForSession("app-victim", "sess-victim").(session.OffloadRawReader).ReadRaw(ctx, victimRef); err != nil || string(got) != "TOP_SECRET_DATA" {
		t.Fatalf("victim object should remain intact: (%q, %v)", string(got), err)
	}
	if len(s3Store.objects) != 1 {
		t.Fatalf("expected 1 remaining object in S3, got %d", len(s3Store.objects))
	}
}
