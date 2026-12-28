package storage

import (
	"maps"
	"slices"
)

func cloneStrings(values []string) []string {
	return append([]string{}, values...)
}

// BuildAppView 只复制管理端允许查看的字段，所有集合均与原始档案隔离。
func BuildAppView(app App) AppView {
	view := AppView{
		AppID: app.AppID, Name: app.Name, Status: app.Status, UpdatedAt: app.UpdatedAt,
		AppPolicy:  app.AppPolicy,
		MCPConfigs: make(map[string]MCPCredentialView, len(app.MCPConfigs)),
	}
	view.AllowedModels = cloneStrings(app.AllowedModels)
	view.AllowedNacosGroups = cloneStrings(app.AllowedNacosGroups)
	if app.ActiveConfigID != nil {
		id := *app.ActiveConfigID
		view.ActiveConfigID = &id
	}
	for name, cred := range app.MCPConfigs {
		keys := slices.AppendSeq(make([]string, 0, len(cred.Headers)), maps.Keys(cred.Headers))
		slices.Sort(keys)
		view.MCPConfigs[name] = MCPCredentialView{HasBearerToken: cred.BearerToken != "", HeaderKeys: keys}
	}
	return view
}
