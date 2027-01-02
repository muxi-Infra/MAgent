package session

import (
	"errors"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// 配置阶段只检查 Store 是否存在，不读取会话历史。
type stubStore struct{ store.Store }

func testOptions() Options {
	return Options{
		Models: ai.NewModels(ai.ModelsOptions{}),
		Model:  &ai.Model{BaseModel: ai.BaseModel{ID: "test"}},
		Store:  stubStore{},
	}
}

func TestNormalizeOptions(t *testing.T) {
	zero := 0
	for _, tc := range []struct {
		name                    string
		retry                   *RetryPolicy
		wantTransport, wantRuns int
	}{
		{"defaults", nil, 2, 1},
		{"disable transport retries", &RetryPolicy{MaxTransportRetries: &zero}, 0, 1},
		{"disable run retries", &RetryPolicy{MaxRunRetries: &zero}, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := testOptions()
			opts.Retry = tc.retry
			got, err := normalizeOptions(opts)
			if err != nil {
				t.Fatal(err)
			}
			if got.ThinkingLevel != ai.ThinkingOff || *got.Compaction != (CompactionPolicy{ReserveTokens: 16384, KeepRecentTokens: 20000}) {
				t.Fatalf("默认配置不符: %v, %+v", got.ThinkingLevel, got.Compaction)
			}
			if *got.Retry.MaxTransportRetries != tc.wantTransport || *got.Retry.MaxRunRetries != tc.wantRuns {
				t.Fatalf("重试次数 = (%d, %d)", *got.Retry.MaxTransportRetries, *got.Retry.MaxRunRetries)
			}
		})
	}
}

func TestInvalidOptions(t *testing.T) {
	negative := -1
	for name, change := range map[string]func(*Options){
		"missing models":          func(o *Options) { o.Models = nil },
		"missing model":           func(o *Options) { o.Model = nil },
		"missing store":           func(o *Options) { o.Store = nil },
		"negative tokens":         func(o *Options) { o.Compaction = &CompactionPolicy{KeepRecentTokens: -1} },
		"negative context":        func(o *Options) { o.Context = &ContextPolicy{OffloadThresholdChars: -1} },
		"invalid ratio":           func(o *Options) { o.Context = &ContextPolicy{PruneTriggerRatio: 1.0} },
		"negative retries":        func(o *Options) { o.Retry = &RetryPolicy{MaxRunRetries: &negative} },
		"invalid cache retention": func(o *Options) { o.StreamDefaults.Cache.Retention = ai.CacheRetention("medium") },
	} {
		t.Run(name, func(t *testing.T) {
			opts := testOptions()
			change(&opts)
			if _, err := newSession(opts); !errors.Is(err, ErrInvalidOptions) {
				t.Fatalf("期望 ErrInvalidOptions，实际: %v", err)
			}
		})
	}
}
