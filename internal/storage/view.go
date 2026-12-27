package storage

import (
	"maps"
	"net/url"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

func cloneStrings(values []string) []string {
	return append([]string{}, values...)
}

func parseBaseURL(raw string) *url.URL {
	if raw == "" || !utf8.ValidString(raw) || raw != strings.TrimSpace(raw) || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return nil
	}
	return u
}

// 旧档案可能把凭据写入端点。只展示可解析的 HTTP(S) 地址，移除用户信息、查询串和片段。
func sanitizeBaseURL(raw string) string {
	u := parseBaseURL(raw)
	if u == nil {
		return ""
	}
	u.User, u.RawQuery, u.ForceQuery = nil, "", false
	u.Fragment, u.RawFragment = "", ""
	return u.String()
}

// BuildAppView 只复制管理端允许查看的字段，所有集合均与原始档案隔离。
func BuildAppView(app App) AppView {
	view := AppView{
		AppID: app.AppID, Name: app.Name, Status: app.Status, UpdatedAt: app.UpdatedAt,
		AppPolicy:       app.AppPolicy,
		AllowedModels:   cloneStrings(app.AllowedModels),
		ProviderConfigs: make(map[string]ProviderCredentialView, len(app.ProviderConfigs)),
		MCPConfigs:      make(map[string]MCPCredentialView, len(app.MCPConfigs)),
	}
	view.AppPolicy.AllowedModels = cloneStrings(app.AllowedModels)
	view.AllowedNacosGroups = cloneStrings(app.AllowedNacosGroups)
	if app.ActiveConfigID != nil {
		id := *app.ActiveConfigID
		view.ActiveConfigID = &id
	}
	for name, cred := range app.ProviderConfigs {
		view.ProviderConfigs[name] = ProviderCredentialView{HasAPIKey: cred.APIKey != "", BaseURL: sanitizeBaseURL(cred.BaseURL)}
	}
	for name, cred := range app.MCPConfigs {
		keys := slices.AppendSeq(make([]string, 0, len(cred.Headers)), maps.Keys(cred.Headers))
		slices.Sort(keys)
		view.MCPConfigs[name] = MCPCredentialView{HasBearerToken: cred.BearerToken != "", HeaderKeys: keys}
	}
	return view
}
