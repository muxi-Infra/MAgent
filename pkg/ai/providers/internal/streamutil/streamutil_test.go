package streamutil_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
)

func TestEmitterBlockIndices(t *testing.T) {
	first := ai.ToolCall{ID: "a", Name: "first", Arguments: json.RawMessage(`{"x":1}`)}
	second := ai.ToolCall{ID: "b", Name: "second", Arguments: json.RawMessage(`{}`)}
	text := ai.TextContent{Text: "text"}
	thinking := ai.ThinkingContent{Thinking: "thinking"}

	t.Run("complete tools followed by text", func(t *testing.T) {
		s, sink := ai.NewAssistantMessageEventStream()
		e := streamutil.NewEmitter(nil, sink)
		e.AddToolCall(first.ID, first.Name, first.Arguments, "")
		e.AddToolCall(second.ID, second.Name, second.Arguments, "")
		e.AppendText(text.Text)
		e.Done(ai.StopReasonToolUse, "", ai.Usage{})
		checkBlockIndices(t, s, []ai.Content{first, second, text})
	})

	t.Run("interleaved incremental tools", func(t *testing.T) {
		s, sink := ai.NewAssistantMessageEventStream()
		e := streamutil.NewEmitter(nil, sink)
		complete := ai.ToolCall{ID: "c", Name: "complete", Arguments: json.RawMessage(`{}`)}
		e.AppendToolCall(7, first.ID, first.Name, `{"x":`, "")
		e.AppendText(text.Text)
		e.AddToolCall(complete.ID, complete.Name, complete.Arguments, "")
		e.AppendToolCall(2, second.ID, second.Name, "{", "")
		e.AppendThinking(thinking.Thinking, "", false)
		e.AppendToolCall(2, "", "", "}", "")
		e.AppendToolCall(7, "", "", "1}", "")
		e.Done(ai.StopReasonToolUse, "", ai.Usage{})
		checkBlockIndices(t, s, []ai.Content{first, text, complete, second, thinking})
	})
}

func checkBlockIndices(t *testing.T, s *ai.AssistantMessageEventStream, want []ai.Content) {
	t.Helper()
	starts := make(map[int]ai.AssistantMessageEvent)
	ends := make(map[int]ai.Content)
	start := func(index int, ev ai.AssistantMessageEvent) {
		t.Helper()
		if _, ok := starts[index]; ok {
			t.Fatalf("duplicate start at index %d: %v", index, ev)
		}
		starts[index] = ev
	}
	end := func(index int, wantStart ai.AssistantMessageEvent, content ai.Content) {
		t.Helper()
		if got := starts[index]; got != wantStart {
			t.Fatalf("end at %d matches start %v, got %v", index, wantStart, got)
		}
		if _, ok := ends[index]; ok {
			t.Fatalf("duplicate end at index %d", index)
		}
		ends[index] = content
	}
	for ev, ok := s.Next(); ok; ev, ok = s.Next() {
		switch ev := ev.(type) {
		case ai.TextStartEvent:
			start(ev.Index, ev)
		case ai.ThinkingStartEvent:
			start(ev.Index, ev)
		case ai.ToolCallStartEvent:
			start(ev.Index, ev)
		case ai.TextEndEvent:
			end(ev.Index, ai.TextStartEvent{Index: ev.Index}, ai.TextContent{Text: ev.Content})
		case ai.ThinkingEndEvent:
			end(ev.Index, ai.ThinkingStartEvent{Index: ev.Index}, ai.ThinkingContent{Thinking: ev.Content})
		case ai.ToolCallEndEvent:
			end(ev.Index, ai.ToolCallStartEvent{Index: ev.Index, ID: ev.ToolCall.ID, Name: ev.ToolCall.Name}, ev.ToolCall)
		}
	}
	if len(starts) != len(ends) {
		t.Fatalf("got %d starts and %d ends", len(starts), len(ends))
	}
	var blocks []ai.Content
	for _, idx := range slices.Sorted(maps.Keys(ends)) {
		blocks = append(blocks, ends[idx])
	}
	if !reflect.DeepEqual(blocks, want) {
		t.Fatalf("blocks in index order = %#v, want %#v", blocks, want)
	}
	msg, err := s.Result()
	if err != nil || msg == nil || !reflect.DeepEqual(msg.Content, blocks) {
		t.Fatalf("Result() = (%+v, %v), want content %#v", msg, err, blocks)
	}
}

func TestWrapHTTPClientPreservesCheckRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/target", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sentinel := errors.New("redirect blocked")
	base := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return sentinel
		},
	}

	wrapped := streamutil.WrapHTTPClient(base, ai.StreamOptions{}, nil)
	resp, err := wrapped.Get(srv.URL + "/redirect")
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("WrapHTTPClient dropped CheckRedirect: err=%v, want %v", err, sentinel)
	}
}

type nonRetryableErr struct{}

func (nonRetryableErr) Error() string   { return "blocked by policy" }
func (nonRetryableErr) Retryable() bool { return false }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWrapHTTPClientSkipsRetryForNonRetryableError(t *testing.T) {
	calls := 0
	base := &http.Client{
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls++
			return nil, nonRetryableErr{}
		}),
	}
	wrapped := streamutil.WrapHTTPClient(base, ai.StreamOptions{}, nil)
	if _, err := wrapped.Get("http://example.com"); err == nil {
		t.Fatal("expected error")
	}
	if calls != 1 {
		t.Fatalf("calls=%d, want 1 (non-retryable error must not be retried)", calls)
	}
}

func TestRunStreamDowngradesCacheRetentionAndPreservesDiagnostics(t *testing.T) {
	mdl := &ai.Model{
		BaseModel:   ai.BaseModel{ID: "short-only", Provider: "test", API: ai.APIOpenAICompletions},
		PromptCache: ai.ModelPromptCache{Short: 5 * time.Minute},
	}

	t.Run("Done preserves downgrade diagnostic and passes resolved opts", func(t *testing.T) {
		var gotRetention ai.CacheRetention
		s := streamutil.RunStream(mdl, ai.RequestContext{}, ai.StreamOptions{
			Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong},
		}, func(_ context.Context, emitter *streamutil.Emitter, resolvedOpts ai.StreamOptions) {
			gotRetention = resolvedOpts.Cache.Retention
			emitter.AppendText("ok")
			emitter.Done(ai.StopReasonStop, "stop", ai.Usage{})
		})
		msg, err := s.Result()
		if err != nil {
			t.Fatalf("Result error: %v", err)
		}
		if gotRetention != ai.CacheRetentionShort {
			t.Fatalf("resolved retention = %q, want %q", gotRetention, ai.CacheRetentionShort)
		}
		if len(msg.Diagnostics) != 1 || msg.Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
			t.Fatalf("Diagnostics = %+v, want 1 downgrade diagnostic", msg.Diagnostics)
		}
	})

	t.Run("Fail preserves non-fatal diagnostic before failure diagnostic", func(t *testing.T) {
		s := streamutil.RunStream(mdl, ai.RequestContext{}, ai.StreamOptions{
			Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong},
		}, func(ctx context.Context, emitter *streamutil.Emitter, _ ai.StreamOptions) {
			emitter.Fail(ctx, errors.New("boom"), ai.Usage{})
		})
		partial, err := s.Result()
		if err == nil || partial == nil {
			t.Fatalf("expected error partial, got partial=%+v err=%v", partial, err)
		}
		if len(partial.Diagnostics) != 2 || partial.Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
			t.Fatalf("Diagnostics = %+v, want downgrade diagnostic followed by error diagnostic", partial.Diagnostics)
		}
	})
}
