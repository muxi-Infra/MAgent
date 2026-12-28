package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/registry"
)

func TestAdminSyncModels(t *testing.T) {
	syncedAt := time.Date(2026, 12, 28, 14, 40, 0, 0, time.UTC)
	ctrl := &mockControl{
		syncModelsFn: func(context.Context) (registry.ModelSyncResult, error) {
			return registry.ModelSyncResult{
				Providers: map[string]registry.ProviderModelSyncStats{
					"mu-xi": {Synced: 25, MatchedCatalog: 18, FallbackDefault: 7},
				},
				SyncedAt: syncedAt,
			}, nil
		},
	}
	h := newTestHandler(ctrl, &mockSessions{})
	resp := doJSONReq(h, http.MethodPost, "/admin/v1/models/sync", "", adminHeaders())
	if resp.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.Code, resp.Body.String())
	}
	var body struct {
		Providers map[string]struct {
			Synced          int `json:"synced"`
			MatchedCatalog  int `json:"matched_catalog"`
			FallbackDefault int `json:"fallback_default"`
		} `json:"providers"`
		SyncedAt time.Time `json:"synced_at"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	got := body.Providers["mu-xi"]
	if got.Synced != 25 || got.MatchedCatalog != 18 || got.FallbackDefault != 7 || !body.SyncedAt.Equal(syncedAt) {
		t.Fatalf("unexpected response body: %s", resp.Body.String())
	}
}

func TestAdminSyncModelsFailure(t *testing.T) {
	ctrl := &mockControl{
		syncModelsFn: func(context.Context) (registry.ModelSyncResult, error) {
			return registry.ModelSyncResult{}, errors.Join(registry.ErrModelSyncFailed, errors.New("provider \"mu-xi\" unreachable"))
		},
	}
	h := newTestHandler(ctrl, &mockSessions{})
	resp := doJSONReq(h, http.MethodPost, "/admin/v1/models/sync", "", adminHeaders())
	if resp.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, body = %s", resp.Code, resp.Body.String())
	}
}
