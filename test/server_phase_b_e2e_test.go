package arch_test

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/httpapi"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/sandbox"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/memory"
)

const (
	phaseBAdminSecret   = "phase-b-admin-secret"
	phaseBAppID         = "phase-b-app"
	phaseBNacosNS       = "prod"
	phaseBNacosGroup    = "phase-b-group"
	phaseBSkillName     = "ops-playbook"
	phaseBSkillMarker   = "OPS_SECRET_PLAYBOOK_MARKER_42"
	phaseBOffloadNeedle = "OFFLOAD_ROW_0500: phase-b-oss-payload-0123456789abcdef"
)

// TestServerPhaseBFullStackE2E 全链路端到端集成测试，串联真实组件：
// httpapi + auth + registry.AppRegistry + service.SessionService +
// storage.NewOSSOffloadRepo(httptest S3) + registry.NewNacos3xSkillClient(httptest Nacos 3.x) +
// sandbox.LocalWorkspaceProvider + mock OpenAI SSE LLM。
//
// 依次覆盖 4 组完整闭环场景：
//  1. App 入驻、脱敏列表查询与令牌轮换（旧令牌立即 401、新令牌生效）；
//  2. Nacos 模式配置激活、私有 Skill 下载挂载、能力自省与热切换 Runtime 租约保护；
//  3. Nacos 不可达时的冷启动快照容灾（config_source=snapshot, degraded=true）及正常对话；
//  4. 真实本地沙箱文件读写 + Nacos Skill 读取 + 高风险 bash 审批 + OSS 超长输出卸载与回检 +
//     SSE 断线游标无重补帧 + 会话归档清理 OSS + 优雅停机排空（Drain -> Shutdown -> CloseAll）。
func TestServerPhaseBFullStackE2E(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()

	// 1. 准备基础目录与 models.yaml（提供 deepseek-chat 与 deepseek-reasoner 两个模型供热切换验证）。
	modelsFile := filepath.Join(t.TempDir(), "models.yaml")
	if err := os.WriteFile(modelsFile, []byte(`models:
  - provider: deepseek
    id: deepseek-chat
    name: DeepSeek Chat
    api: openai-completions
    baseUrl: https://api.deepseek.com/v1
    input: [text]
    contextWindow: 65536
    maxTokens: 8192
    reasoning: false
  - provider: deepseek
    id: deepseek-reasoner
    name: DeepSeek Reasoner
    api: openai-completions
    baseUrl: https://api.deepseek.com/v1
    input: [text]
    contextWindow: 65536
    maxTokens: 8192
    reasoning: false
`), 0o600); err != nil {
		t.Fatalf("write models.yaml: %v", err)
	}

	// 显式指定持久化的 Nacos 缓存目录以支持冷启动快照恢复；退出前恢复写权限避免只读 0555 目录阻塞 TempDir 清理。
	nacosCacheDir := filepath.Join(t.TempDir(), "nacos-cache")
	t.Cleanup(func() { phaseBMakeWritable(nacosCacheDir) })

	sandboxRootDir := filepath.Join(t.TempDir(), "sandbox-root")

	// 2. 启动外部基础设施 httptest 桩：S3 对象存储、Nacos 3.x Skill 仓库、OpenAI SSE 模型服务。
	s3Stub := newPhaseBFakeS3Server("phase-b-bucket")
	s3HTTP := httptest.NewServer(s3Stub.handler())
	defer s3HTTP.Close()

	skillStub := newPhaseBNacosSkillServer(t)
	skillStub.Put(phaseBSkillName, "v1.0.0", map[string]string{
		"SKILL.md":         fmt.Sprintf("---\nname: %s\ndescription: 运维操作手册\n---\n# Ops Playbook\n%s\n", phaseBSkillName, phaseBSkillMarker),
		"scripts/check.sh": "#!/bin/sh\necho ok\n",
	})
	skillHTTP := httptest.NewServer(skillStub.handler())
	defer skillHTTP.Close()

	llmStub := newPhaseBMockOpenAIServer(t)
	llmHTTP := httptest.NewServer(llmStub.handler())
	defer llmHTTP.Close()

	// 3. 装配真实 Phase B 基础设施客户端（OSS OffloadRepo / Nacos3xSkillClient / LocalWorkspaceProvider）。
	cfg := config.Default()
	cfg.ModelsFile = modelsFile
	cfg.Server.AdminToken = phaseBAdminSecret
	cfg.Limits.ApprovalTimeout = 10 * time.Second
	cfg.Limits.SSEHeartbeatInterval = 50 * time.Millisecond
	cfg.Nacos = config.NacosConfig{
		ServerAddr: skillHTTP.URL + "/nacos",
		Namespace:  phaseBNacosNS,
		Username:   "nacos",
		Password:   "nacos",
		CacheDir:   nacosCacheDir,
		SkillTTL:   5 * time.Minute,
	}
	cfg.OSS = config.OSSConfig{
		Endpoint:        s3HTTP.URL,
		Bucket:          "phase-b-bucket",
		Region:          "cn-east-1",
		AccessKeyID:     "phase-b-ak",
		AccessKeySecret: "phase-b-sk",
		Prefix:          "offload",
		Timeout:         10 * time.Second,
	}
	cfg.Sandbox = config.SandboxConfig{
		Provider: config.SandboxProviderLocal,
		Local: config.LocalSandboxConfig{
			RootDir: sandboxRootDir,
			Timeout: 15 * time.Second,
		},
	}

	offloadRepo, err := storage.NewOSSOffloadRepo(cfg.OSS, s3HTTP.Client())
	if err != nil {
		t.Fatalf("NewOSSOffloadRepo: %v", err)
	}
	skillClient, err := registry.NewNacos3xSkillClient(cfg.Nacos, skillHTTP.Client())
	if err != nil {
		t.Fatalf("NewNacos3xSkillClient: %v", err)
	}
	wsProvider, err := sandbox.NewLocalWorkspaceProvider(cfg.Sandbox.Local)
	if err != nil {
		t.Fatalf("NewLocalWorkspaceProvider: %v", err)
	}

	platStore := newPhaseBPlatformStore()
	nacosCfg := newPhaseBNacosConfigClient()

	// newStack 基于同一持久化存储与真实组件装配完整 HTTP/SSE 服务实例（含真实 http.Server 便于验证优雅停机）。
	newStack := func(t *testing.T) *phaseBServerStack {
		t.Helper()
		runRootCtx, cancelRunRoot := context.WithCancel(context.Background())
		var reg *registry.AppRegistry

		svc := service.NewSessionService(service.ServiceDependencies{
			RootCtx:      runRootCtx,
			Config:       cfg,
			Store:        platStore,
			SessionStore: platStore.sessionStoreProvider(),
			Offload:      offloadRepo,
			GetRuntime: func(appID string) (*runtime.Runtime, error) {
				return reg.GetRuntime(appID)
			},
			AcquireRuntime: func(appID string) (*runtime.Runtime, func(), error) {
				return reg.AcquireRuntime(appID)
			},
			CheckAgentReady: func(c context.Context, appID, agentID string) error {
				err := reg.CheckAgentReady(c, appID, agentID)
				switch {
				case errors.Is(err, registry.ErrProfileUnavailable):
					return service.ErrProfileUnavailable
				case errors.Is(err, registry.ErrMCPUnavailable):
					return service.ErrMCPUnavailable
				case errors.Is(err, registry.ErrForbidden):
					return service.ErrForbidden
				case errors.Is(err, registry.ErrNotFound):
					return service.ErrNotFound
				default:
					return err
				}
			},
		})

		// 与 test/registry_service_integration_test.go 保持一致：auth.EndpointValidator 硬禁 127.0.0.0/8，
		// 集成测试对接本地 httptest OpenAI 服务端时将 EndpointValidator/HTTPClient 留空以允许本地回环调用。
		reg = registry.NewAppRegistry(registry.RegistryDependencies{
			Config:            cfg,
			Store:             platStore,
			PromptHandler:     svc.PromptHandler(),
			WorkspaceProvider: wsProvider,
			Offload:           offloadRepo,
			ConfigClient:      nacosCfg,
			SkillClient:       skillClient,
		})

		if err := reg.Start(ctx); err != nil {
			cancelRunRoot()
			t.Fatalf("reg.Start: %v", err)
		}

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			cancelRunRoot()
			reg.CloseAll(ctx)
			t.Fatalf("net.Listen: %v", err)
		}
		httpSrv := &http.Server{
			Handler: httpapi.NewHandler(httpapi.Dependencies{
				Control:              reg,
				Sessions:             svc,
				AdminToken:           phaseBAdminSecret,
				AppLookup:            reg.LookupAppByTokenHash,
				SSEHeartbeatInterval: cfg.Limits.SSEHeartbeatInterval,
			}),
			ReadHeaderTimeout: 5 * time.Second,
		}
		serveDone := make(chan struct{})
		go func() {
			defer close(serveDone)
			_ = httpSrv.Serve(ln)
		}()

		stack := &phaseBServerStack{
			baseURL:       "http://" + ln.Addr().String(),
			client:        &http.Client{},
			reg:           reg,
			svc:           svc,
			httpSrv:       httpSrv,
			cancelRunRoot: cancelRunRoot,
			serveDone:     serveDone,
		}
		t.Cleanup(func() { stack.close(t) })
		return stack
	}

	// =========================================================================
	// 场景 1：App 入驻、列表校验与令牌轮换
	// =========================================================================
	stack1 := newStack(t)

	adminHdrs := map[string]string{auth.HeaderAdminToken: phaseBAdminSecret}
	createAppBody := fmt.Sprintf(`{
		"app_id": %q,
		"name": "Phase B App",
		"provider_configs": {"deepseek": {"api_key": "sk-phase-b-secret", "base_url": %q}},
		"allowed_models": ["deepseek/deepseek-chat", "deepseek/deepseek-reasoner"],
		"allowed_nacos_groups": [%q],
		"max_qps": 100,
		"max_concurrent_runs": 20,
		"max_user_concurrent_runs": 5
	}`, phaseBAppID, llmHTTP.URL+"/v1", phaseBNacosGroup)

	resp := stack1.doReq(t, http.MethodPost, "/admin/v1/apps", createAppBody, adminHdrs)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /admin/v1/apps status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	var createdApp registry.CreateAppResult
	phaseBDecodeJSON(t, resp, &createdApp)
	if createdApp.AppID != phaseBAppID || createdApp.AppToken == "" || createdApp.Status != storage.AppStatusActive {
		t.Fatalf("unexpected CreateAppResult: %+v", createdApp)
	}
	oldToken := createdApp.AppToken

	// GET /admin/v1/apps 验证入驻列表与密钥脱敏。
	resp = stack1.doReq(t, http.MethodGet, "/admin/v1/apps", "", adminHdrs)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /admin/v1/apps status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	var listedApps struct {
		Items []storage.AppView `json:"items"`
		Total int               `json:"total"`
	}
	phaseBDecodeJSON(t, resp, &listedApps)
	if listedApps.Total != 1 || len(listedApps.Items) != 1 || listedApps.Items[0].AppID != phaseBAppID {
		t.Fatalf("unexpected GET /admin/v1/apps: %+v", listedApps)
	}
	if !listedApps.Items[0].ProviderConfigs["deepseek"].HasAPIKey {
		t.Fatalf("expected has_api_key=true in AppView: %+v", listedApps.Items[0].ProviderConfigs)
	}

	// POST /admin/v1/apps/{app_id}/rotate-token：旧令牌立即 401，新令牌生效。
	resp = stack1.doReq(t, http.MethodPost, "/admin/v1/apps/"+phaseBAppID+"/rotate-token", "", adminHdrs)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("rotate-token status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	var rotated registry.RotateTokenResult
	phaseBDecodeJSON(t, resp, &rotated)
	if rotated.AppToken == "" || rotated.AppToken == oldToken {
		t.Fatalf("expected rotated token distinct from old token")
	}
	appToken := rotated.AppToken

	oldHdrs := map[string]string{auth.HeaderAuthorization: "Bearer " + oldToken}
	resp = stack1.doReq(t, http.MethodGet, "/v1/agents", "", oldHdrs)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("old token expected 401, got %d", resp.StatusCode)
	}

	appHdrs := map[string]string{auth.HeaderAuthorization: "Bearer " + appToken}
	resp = stack1.doReq(t, http.MethodGet, "/v1/agents", "", appHdrs)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("new token expected 200, got %d", resp.StatusCode)
	}

	// =========================================================================
	// 场景 2：Nacos 配置激活、Skill 挂载、能力自省与热切换 Runtime 租约保护
	// =========================================================================
	buildRuntimeYAML := func(modelID string) string {
		return fmt.Sprintf(`skillSources:
  - from: nacos
    namespace: %s
    group: %s
    skills: ["%s"]
profiles:
  coder:
    description: Phase B Sandbox Coder
    provider: deepseek
    model: %s
    sandbox: true
    skills: ["%s"]
    approval:
      default: allow
      rules:
        bash: ask
    systemPromptSource:
      from: nacos
      namespace: %s
      group: %s
      dataId: prompt.md
`, phaseBNacosNS, phaseBNacosGroup, phaseBSkillName, modelID, phaseBSkillName, phaseBNacosNS, phaseBNacosGroup)
	}

	nacosCfg.Set(phaseBNacosNS, phaseBNacosGroup, "prompt.md", "SYSTEM_PROMPT_V1")
	nacosCfg.Set(phaseBNacosNS, phaseBNacosGroup, "runtime.yaml", buildRuntimeYAML("deepseek-chat"))

	createCfgBody := fmt.Sprintf(`{
		"name": "nacos-v1",
		"config_mode": "nacos",
		"nacos_namespace": %q,
		"nacos_group": %q,
		"nacos_data_id": "runtime.yaml",
		"activate": true
	}`, phaseBNacosNS, phaseBNacosGroup)
	resp = stack1.doReq(t, http.MethodPost, "/v1/configs", createCfgBody, appHdrs)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/configs status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	var createdCfg registry.ConfigCreateResult
	phaseBDecodeJSON(t, resp, &createdCfg)
	if !createdCfg.Activated || !slices.Contains(createdCfg.Agents, "coder") {
		t.Fatalf("unexpected CreateConfigResult: %+v", createdCfg)
	}

	// 验证真实 Nacos3xSkillClient 完成了登录、版本查询与 zip 下载。
	if skillStub.loginCalls.Load() < 1 || skillStub.detailCalls.Load() < 1 || skillStub.downloadCalls.Load() < 1 {
		t.Fatalf("expected Nacos3xSkillClient calls (login=%d detail=%d download=%d)",
			skillStub.loginCalls.Load(), skillStub.detailCalls.Load(), skillStub.downloadCalls.Load())
	}

	// 验证 GET /v1/agents、/v1/skills、/v1/tools 反映在线配置、私有 Nacos Skill 及沙箱/卸载工具。
	var agentsResp struct {
		Items []registry.AgentSummary `json:"items"`
	}
	resp = stack1.doReq(t, http.MethodGet, "/v1/agents", "", appHdrs)
	phaseBDecodeJSON(t, resp, &agentsResp)
	if len(agentsResp.Items) != 1 || agentsResp.Items[0].AgentID != "coder" ||
		!agentsResp.Items[0].Sandbox || !agentsResp.Items[0].Ready ||
		agentsResp.Items[0].Model != "deepseek-chat" ||
		!slices.Contains(agentsResp.Items[0].Skills, phaseBSkillName) {
		t.Fatalf("unexpected GET /v1/agents: %+v", agentsResp.Items)
	}

	var skillsResp struct {
		Items []registry.SkillSummary `json:"items"`
	}
	resp = stack1.doReq(t, http.MethodGet, "/v1/skills", "", appHdrs)
	phaseBDecodeJSON(t, resp, &skillsResp)
	foundSkill := false
	for _, sk := range skillsResp.Items {
		if sk.Name == phaseBSkillName && sk.Scope == "private" && sk.Source == "nacos" {
			foundSkill = true
			break
		}
	}
	if !foundSkill {
		t.Fatalf("expected private nacos skill %q in GET /v1/skills, got %+v", phaseBSkillName, skillsResp.Items)
	}

	var toolsResp struct {
		Items []registry.ToolSummary `json:"items"`
	}
	resp = stack1.doReq(t, http.MethodGet, "/v1/tools", "", appHdrs)
	phaseBDecodeJSON(t, resp, &toolsResp)
	toolSet := make(map[string]bool, len(toolsResp.Items))
	for _, item := range toolsResp.Items {
		toolSet[item.Name] = true
	}
	for _, wantTool := range []string{"bash", "read_file", "write_file", "read_offload", "grep_offload", "stage_offload"} {
		if !toolSet[wantTool] {
			t.Fatalf("expected tool %q in GET /v1/tools, got %+v", wantTool, toolsResp.Items)
		}
	}

	// 发起在途 Run 1，挂起于 mock LLM，期间推送 Nacos 模型与提示词热切换。
	oldRT, err := stack1.reg.GetRuntime(phaseBAppID)
	if err != nil {
		t.Fatalf("GetRuntime oldRT: %v", err)
	}

	hotUserHdrs := map[string]string{
		auth.HeaderAuthorization: "Bearer " + appToken,
		auth.HeaderUserID:        "user-hot",
	}
	run1Done := make(chan []phaseBSSEFrame, 1)
	run1Err := make(chan error, 1)
	go func() {
		r, err := stack1.doReqErr(http.MethodPost, "/v1/runs", `{"agent_id":"coder","ephemeral":true,"input":{"text":"hot-reload-v1"}}`, hotUserHdrs)
		if err != nil {
			run1Err <- err
			return
		}
		defer func() { _ = r.Body.Close() }()
		if r.StatusCode != http.StatusOK {
			run1Err <- fmt.Errorf("run1 status=%d", r.StatusCode)
			return
		}
		frames, err := phaseBReadAllSSE(r.Body)
		if err != nil {
			run1Err <- err
			return
		}
		run1Done <- frames
	}()

	phaseBWaitChan(t, llmStub.hotV1Entered, 5*time.Second, "hot-reload v1 run enters mock LLM")

	// 推送热更新：切换模型为 deepseek-reasoner 且提示词切为 SYSTEM_PROMPT_V2。
	nacosCfg.Set(phaseBNacosNS, phaseBNacosGroup, "prompt.md", "SYSTEM_PROMPT_V2")
	nacosCfg.Push(phaseBNacosNS, phaseBNacosGroup, "runtime.yaml", buildRuntimeYAML("deepseek-reasoner"))

	// 等待新 Runtime 上线并验证旧 Runtime 在 Run 1 持有租约期间绝不被提前关闭。
	phaseBWaitUntil(t, 5*time.Second, func() bool {
		curRT, err := stack1.reg.GetRuntime(phaseBAppID)
		return err == nil && curRT != nil && curRT != oldRT
	}, "hot reload swaps Runtime")

	if oldRT.Status().Closed {
		t.Fatal("old Runtime closed prematurely while in-flight Run 1 still holds lease")
	}

	// 放行 Run 1，校验正常结算且结算后旧 Runtime 精确关闭。
	llmStub.releaseHotV1()
	select {
	case err := <-run1Err:
		t.Fatalf("run1 failed: %v", err)
	case frames := <-run1Done:
		phaseBAssertSettledOK(t, frames, "hot-v1-reply")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for run1 SSE completion")
	}

	phaseBWaitUntil(t, 5*time.Second, func() bool {
		return oldRT.Status().Closed
	}, "old Runtime closes after Run 1 releases lease")

	// 发起后续 Run 2，验证命中热更新后的新模型（deepseek-reasoner）与新提示词（SYSTEM_PROMPT_V2）。
	resp = stack1.doReq(t, http.MethodPost, "/v1/runs", `{"agent_id":"coder","ephemeral":true,"input":{"text":"hot-reload-v2"}}`, hotUserHdrs)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("run2 status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	run2Frames, err := phaseBReadAllSSE(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read run2 SSE: %v", err)
	}
	phaseBAssertSettledOK(t, run2Frames, "hot-v2-reply")

	v2Obs := llmStub.observation("hot-reload-v2")
	if v2Obs.model != "deepseek-reasoner" || !strings.Contains(v2Obs.systemPrompt, "SYSTEM_PROMPT_V2") {
		t.Fatalf("run2 did not observe hot-reloaded config: %+v", v2Obs)
	}

	// =========================================================================
	// 场景 3：冷启动快照容灾（Nacos GetConfig 失败 -> 降级读取快照并正常处理对话）
	// =========================================================================
	stack1.close(t)
	nacosCfg.SetFailGet(true)

	stack2 := newStack(t)
	resp = stack2.doReq(t, http.MethodGet, "/v1/runtime/status", "", appHdrs)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/runtime/status status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	var rtStatus registry.RuntimeStatus
	phaseBDecodeJSON(t, resp, &rtStatus)
	if rtStatus.ConfigSource != "snapshot" || !rtStatus.Degraded || rtStatus.LastReloadError == "" {
		t.Fatalf("expected snapshot degraded status on cold start failover, got %+v", rtStatus)
	}

	// 快照降级态下直接发起真实 POST /v1/runs 仍须完整成功。
	resp = stack2.doReq(t, http.MethodPost, "/v1/runs", `{"agent_id":"coder","ephemeral":true,"input":{"text":"snapshot-check"}}`, hotUserHdrs)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("snapshot POST /v1/runs status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	snapFrames, err := phaseBReadAllSSE(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read snapshot run SSE: %v", err)
	}
	phaseBAssertSettledOK(t, snapFrames, "snapshot-ok")

	snapObs := llmStub.observation("snapshot-check")
	if snapObs.model != "deepseek-reasoner" || !strings.Contains(snapObs.systemPrompt, "SYSTEM_PROMPT_V2") {
		t.Fatalf("snapshot run did not preserve last_known_good model/prompt: %+v", snapObs)
	}

	stack2.close(t)
	nacosCfg.SetFailGet(false)

	// =========================================================================
	// 场景 4：全栈对话 + 本地沙箱 + Nacos Skill 读取 + 审批 + OSS 卸载回检 +
	//         SSE 断线游标无重补帧 + 优雅停机排空
	// =========================================================================
	stack3 := newStack(t)
	userHdrs := map[string]string{
		auth.HeaderAuthorization: "Bearer " + appToken,
		auth.HeaderUserID:        "user-sandbox",
	}

	// 4.1 创建持久化会话并启动全栈沙箱对话。
	resp = stack3.doReq(t, http.MethodPost, "/v1/sessions", `{"agent_id":"coder","title":"phase-b-sandbox"}`, userHdrs)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/sessions status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	var createdSess struct {
		SessionID string `json:"session_id"`
	}
	phaseBDecodeJSON(t, resp, &createdSess)
	sessID := createdSess.SessionID

	runResp := stack3.doReq(t, http.MethodPost, "/v1/sessions/"+sessID+"/runs", `{"input":{"text":"sandbox-full-flow"}}`, userHdrs)
	if runResp.StatusCode != http.StatusOK {
		t.Fatalf("start sandbox run status=%d, body=%s", runResp.StatusCode, phaseBReadBody(t, runResp))
	}
	runID := runResp.Header.Get(httpapi.HeaderRunID)
	if runID == "" {
		_ = runResp.Body.Close()
		t.Fatal("missing X-Run-Id header on sandbox run")
	}

	// 4.2 Client 1 持续读取 SSE 直至收到 bash 高风险工具的 approval_required，随后主动断开连接模拟断线。
	reader1 := newPhaseBSSEReader(runResp.Body)
	var preFrames []phaseBSSEFrame
	var approvalFrame phaseBSSEFrame
	for {
		f, ok, err := reader1.Next()
		if err != nil {
			_ = runResp.Body.Close()
			t.Fatalf("read pre-approval SSE: %v", err)
		}
		if !ok {
			_ = runResp.Body.Close()
			t.Fatalf("SSE closed before approval_required; frames=%+v", preFrames)
		}
		preFrames = append(preFrames, f)
		if f.Event == "approval_required" {
			approvalFrame = f
			break
		}
	}
	_ = runResp.Body.Close()

	var approvalPayload service.ApprovalRequiredEvent
	if err := json.Unmarshal([]byte(approvalFrame.Data), &approvalPayload); err != nil {
		t.Fatalf("unmarshal approval_required: %v", err)
	}
	if approvalPayload.ToolCallID != "call_bash_big" || approvalPayload.ToolName != "bash" {
		t.Fatalf("unexpected approval_required payload: %+v", approvalPayload)
	}

	// 4.3 客户端提交审批放行，驱动后台继续执行 bash（写/读沙箱 + 读 Nacos Skill + 输出 50KB 触发 OSS 卸载）与 grep_offload。
	approvePath := fmt.Sprintf("/v1/sessions/%s/runs/%s/approvals/%s", sessID, runID, approvalPayload.ToolCallID)
	resp = stack3.doReq(t, http.MethodPost, approvePath, `{"allow":true,"reason":"phase-b-approved"}`, userHdrs)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST approvals status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	_ = resp.Body.Close()

	// 等待后台 Run 执行完 bash + OSS 卸载 + grep_offload 并进入终轮停顿点，此时沙箱运行目录仍应存在。
	phaseBWaitChan(t, llmStub.sandboxFinalEntered, 10*time.Second, "sandbox run reaches final turn")

	activeSandboxDirs, err := os.ReadDir(sandboxRootDir)
	if err != nil || len(activeSandboxDirs) == 0 {
		t.Fatalf("expected active run-* dir under %s during sandbox run, got (%d, %v)", sandboxRootDir, len(activeSandboxDirs), err)
	}

	// 4.4 Client 2 携带 Last-Event-ID 断线重连 GET /v1/sessions/{id}/events?run_id={run_id}，无重补发缺失事件并衔接至 run_settled。
	reconnHdrs := map[string]string{
		auth.HeaderAuthorization:  "Bearer " + appToken,
		auth.HeaderUserID:         "user-sandbox",
		httpapi.HeaderLastEventID: strconv.FormatInt(approvalFrame.ID, 10),
	}
	reconnResp := stack3.doReq(t, http.MethodGet, "/v1/sessions/"+sessID+"/events?run_id="+runID, "", reconnHdrs)
	if reconnResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE reconnect status=%d, body=%s", reconnResp.StatusCode, phaseBReadBody(t, reconnResp))
	}
	if gotRunID := reconnResp.Header.Get(httpapi.HeaderRunID); gotRunID != runID {
		_ = reconnResp.Body.Close()
		t.Fatalf("reconnect X-Run-Id=%q, want %q", gotRunID, runID)
	}

	llmStub.releaseSandboxFinal()
	reconnFrames, err := phaseBReadAllSSE(reconnResp.Body)
	_ = reconnResp.Body.Close()
	if err != nil {
		t.Fatalf("read reconnected SSE: %v", err)
	}

	// 校验重连补帧严格从 approvalFrame.ID+1 连续递增、无重复，并覆盖 bash/grep_offload 与最终 run_settled。
	if len(reconnFrames) == 0 {
		t.Fatal("expected missed frames on SSE reconnect")
	}
	seenIDs := make(map[int64]bool, len(reconnFrames))
	wantNextID := approvalFrame.ID + 1
	var sawBashEnd, sawGrepEnd bool
	for _, f := range reconnFrames {
		if f.ID != wantNextID {
			t.Fatalf("reconnect SSE ID gap/duplicate: got id=%d, want %d (frames=%+v)", f.ID, wantNextID, reconnFrames)
		}
		if seenIDs[f.ID] {
			t.Fatalf("duplicate SSE frame id=%d", f.ID)
		}
		seenIDs[f.ID] = true
		wantNextID++
		if f.Event == "tool_end" && strings.Contains(f.Data, `"tool_name":"bash"`) {
			sawBashEnd = true
		}
		if f.Event == "tool_end" && strings.Contains(f.Data, `"tool_name":"grep_offload"`) {
			sawGrepEnd = true
		}
	}
	if !sawBashEnd || !sawGrepEnd {
		t.Fatalf("expected reconnected SSE to replay bash and grep_offload tool_end; frames=%+v", reconnFrames)
	}
	phaseBAssertSettledOK(t, reconnFrames, "phase-b-all-verified")

	// 4.5 校验 Run 结算后本地沙箱临时目录已被彻底清场，无残留 run-* 目录。
	leftoverDirs, err := os.ReadDir(sandboxRootDir)
	if err != nil {
		t.Fatalf("ReadDir sandboxRootDir: %v", err)
	}
	if len(leftoverDirs) != 0 {
		names := make([]string, 0, len(leftoverDirs))
		for _, d := range leftoverDirs {
			names = append(names, d.Name())
		}
		t.Fatalf("expected sandbox rootDir cleaned after run settle, leftover=%v", names)
	}

	// 4.6 校验真实 OSS OffloadRepo 已通过 S3 PutObject/GetObject 完成超长输出卸载与回检，且审批日志已落库。
	expectedS3Key := fmt.Sprintf("offload/%s/%s/call_bash_big", phaseBAppID, sessID)
	s3Obj, exists := s3Stub.object(expectedS3Key)
	if !exists {
		t.Fatalf("expected offloaded object %q in S3 stub, keys=%v", expectedS3Key, s3Stub.keys())
	}
	if !strings.Contains(string(s3Obj), "hello-local-sandbox-phase-b") ||
		!strings.Contains(string(s3Obj), phaseBSkillMarker) ||
		!strings.Contains(string(s3Obj), phaseBOffloadNeedle) {
		t.Fatalf("offloaded S3 payload missing expected sandbox/skill/output markers")
	}
	if s3Stub.putCalls.Load() < 1 || s3Stub.getCalls.Load() < 1 {
		t.Fatalf("expected S3 PUT and GET calls (put=%d get=%d)", s3Stub.putCalls.Load(), s3Stub.getCalls.Load())
	}
	if !platStore.hasApprovalDecision("call_bash_big", storage.ApprovalDecisionApproved) {
		t.Fatal("expected approved audit log recorded in PlatformStore")
	}

	// 归档会话并验证 S3 DeleteObjects 同步清除了该会话的卸载对象。
	resp = stack3.doReq(t, http.MethodDelete, "/v1/sessions/"+sessID, "", userHdrs)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /v1/sessions status=%d, body=%s", resp.StatusCode, phaseBReadBody(t, resp))
	}
	_ = resp.Body.Close()
	if _, stillExists := s3Stub.object(expectedS3Key); stillExists {
		t.Fatalf("expected S3 offload object %q deleted on session archive", expectedS3Key)
	}
	if s3Stub.deleteCalls.Load() < 1 {
		t.Fatal("expected S3 DeleteObjects call on session archive")
	}

	// 4.7 优雅停机排空（svc.Drain + srv.Shutdown + reg.CloseAll）：在途 HTTP/SSE Run 须完整结算后再退出。
	drainRunFramesCh := make(chan []phaseBSSEFrame, 1)
	drainRunErrCh := make(chan error, 1)
	go func() {
		r, err := stack3.doReqErr(http.MethodPost, "/v1/runs", `{"agent_id":"coder","ephemeral":true,"input":{"text":"drain-in-flight"}}`, userHdrs)
		if err != nil {
			drainRunErrCh <- err
			return
		}
		defer func() { _ = r.Body.Close() }()
		if r.StatusCode != http.StatusOK {
			drainRunErrCh <- fmt.Errorf("drain run status=%d", r.StatusCode)
			return
		}
		frames, err := phaseBReadAllSSE(r.Body)
		if err != nil {
			drainRunErrCh <- err
			return
		}
		drainRunFramesCh <- frames
	}()

	phaseBWaitChan(t, llmStub.drainEntered, 5*time.Second, "drain in-flight run enters mock LLM")

	drainDone := make(chan error, 1)
	go func() {
		drainCtx, cancelDrain := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelDrain()
		if err := stack3.svc.Drain(drainCtx); err != nil {
			drainDone <- fmt.Errorf("svc.Drain: %w", err)
			return
		}
		stack3.cancelRunRoot()

		httpCtx, cancelHTTP := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelHTTP()
		if err := stack3.httpSrv.Shutdown(httpCtx); err != nil {
			drainDone <- fmt.Errorf("httpSrv.Shutdown: %w", err)
			return
		}
		<-stack3.serveDone

		regCtx, cancelReg := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelReg()
		stack3.reg.CloseAll(regCtx)
		stack3.markClosed()
		drainDone <- nil
	}()

	// 确认 svc.Drain 已接管：新发起的 /v1/runs 立即返回 503 service_unavailable，同时排空协程正等待在途 Run 收尾。
	phaseBWaitUntil(t, 5*time.Second, func() bool {
		r, err := stack3.doReqErr(http.MethodPost, "/v1/runs", `{"agent_id":"coder","ephemeral":true,"input":{"text":"rejected-during-drain"}}`, userHdrs)
		if err != nil {
			return false
		}
		_ = r.Body.Close()
		return r.StatusCode == http.StatusServiceUnavailable
	}, "new run rejected with 503 during drain")

	select {
	case err := <-drainDone:
		t.Fatalf("graceful drain returned prematurely while in-flight run was still blocked: %v", err)
	default:
	}

	// 放行在途 Run，验证 SSE 流完整收到 run_settled，且整个优雅停机链路无错退出。
	llmStub.releaseDrain()

	select {
	case err := <-drainRunErrCh:
		t.Fatalf("in-flight run during drain failed: %v", err)
	case frames := <-drainRunFramesCh:
		phaseBAssertSettledOK(t, frames, "drain-settled-cleanly")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for in-flight run to settle during drain")
	}

	select {
	case err := <-drainDone:
		if err != nil {
			t.Fatalf("graceful drain sequence failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for graceful drain sequence")
	}
}

// ---- 服务实例生命周期与 HTTP/SSE 辅助 ----

type phaseBServerStack struct {
	baseURL       string
	client        *http.Client
	reg           *registry.AppRegistry
	svc           *service.SessionService
	httpSrv       *http.Server
	cancelRunRoot context.CancelFunc
	serveDone     chan struct{}
	closeOnce     sync.Once
}

func (s *phaseBServerStack) markClosed() {
	s.closeOnce.Do(func() {})
}

func (s *phaseBServerStack) close(t *testing.T) {
	t.Helper()
	s.closeOnce.Do(func() {
		drainCtx, cancelDrain := context.WithTimeout(context.Background(), 5*time.Second)
		_ = s.svc.Drain(drainCtx)
		cancelDrain()
		s.cancelRunRoot()

		httpCtx, cancelHTTP := context.WithTimeout(context.Background(), 5*time.Second)
		_ = s.httpSrv.Shutdown(httpCtx)
		cancelHTTP()
		<-s.serveDone

		regCtx, cancelReg := context.WithTimeout(context.Background(), 5*time.Second)
		s.reg.CloseAll(regCtx)
		cancelReg()
	})
}

func (s *phaseBServerStack) doReqErr(method, path, body string, hdrs map[string]string) (*http.Response, error) {
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, s.baseURL+path, r)
	if err != nil {
		return nil, err
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	return s.client.Do(req)
}

func (s *phaseBServerStack) doReq(t *testing.T, method, path, body string, hdrs map[string]string) *http.Response {
	t.Helper()
	resp, err := s.doReqErr(method, path, body, hdrs)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, path, err)
	}
	return resp
}

type phaseBSSEFrame struct {
	ID    int64
	Event string
	Data  string
}

type phaseBSSEReader struct {
	sc *bufio.Scanner
}

func newPhaseBSSEReader(r io.Reader) *phaseBSSEReader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	return &phaseBSSEReader{sc: sc}
}

func (r *phaseBSSEReader) Next() (phaseBSSEFrame, bool, error) {
	var cur phaseBSSEFrame
	for r.sc.Scan() {
		line := r.sc.Text()
		switch {
		case line == "":
			if cur.Event != "" {
				return cur, true, nil
			}
		case strings.HasPrefix(line, ":"):
			// 心跳帧不计入业务帧。
		case strings.HasPrefix(line, "id: "):
			id, err := strconv.ParseInt(strings.TrimPrefix(line, "id: "), 10, 64)
			if err != nil {
				return phaseBSSEFrame{}, false, fmt.Errorf("invalid SSE id %q: %w", line, err)
			}
			cur.ID = id
		case strings.HasPrefix(line, "event: "):
			cur.Event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			cur.Data = strings.TrimPrefix(line, "data: ")
		}
	}
	if err := r.sc.Err(); err != nil {
		return phaseBSSEFrame{}, false, err
	}
	return phaseBSSEFrame{}, false, nil
}

func phaseBReadAllSSE(r io.Reader) ([]phaseBSSEFrame, error) {
	reader := newPhaseBSSEReader(r)
	var out []phaseBSSEFrame
	for {
		f, ok, err := reader.Next()
		if err != nil {
			return out, err
		}
		if !ok {
			return out, nil
		}
		out = append(out, f)
	}
}

func phaseBAssertSettledOK(t *testing.T, frames []phaseBSSEFrame, wantText string) {
	t.Helper()
	if len(frames) == 0 {
		t.Fatal("empty SSE frame stream")
	}
	last := frames[len(frames)-1]
	if last.Event != "run_settled" {
		t.Fatalf("last SSE frame event=%q, want run_settled (frames=%+v)", last.Event, frames)
	}
	var settled service.RunSettledEvent
	if err := json.Unmarshal([]byte(last.Data), &settled); err != nil {
		t.Fatalf("unmarshal run_settled: %v", err)
	}
	if settled.Status != "settled" {
		t.Fatalf("expected settled status, got %+v", settled)
	}
	if wantText != "" {
		found := false
		for _, f := range frames {
			if (f.Event == "message_delta" || f.Event == "message_end") && strings.Contains(f.Data, wantText) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected reply text %q in SSE frames, got %+v", wantText, frames)
		}
	}
}

func phaseBDecodeJSON(t *testing.T, resp *http.Response, dst any) {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		t.Fatalf("decode JSON response: %v", err)
	}
}

func phaseBReadBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	return string(raw)
}

func phaseBWaitChan(t *testing.T, ch <-chan struct{}, timeout time.Duration, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for %s", label)
	}
}

func phaseBWaitUntil(t *testing.T, timeout time.Duration, cond func() bool, label string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", label)
}

func phaseBMakeWritable(root string) {
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, _ error) error {
		if d == nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o700)
		} else {
			_ = os.Chmod(p, 0o600)
		}
		return nil
	})
}

// ---- Mock OpenAI SSE 服务端（精准驱动热切换、沙箱多轮工具与优雅停机屏障） ----

type phaseBLLMObservation struct {
	model        string
	systemPrompt string
}

type phaseBMockOpenAIServer struct {
	t *testing.T

	hotV1Entered     chan struct{}
	hotV1Release     chan struct{}
	hotV1EnteredOnce sync.Once
	hotV1ReleaseOnce sync.Once

	sandboxFinalEntered     chan struct{}
	sandboxFinalRelease     chan struct{}
	sandboxFinalEnteredOnce sync.Once
	sandboxFinalReleaseOnce sync.Once

	drainEntered     chan struct{}
	drainRelease     chan struct{}
	drainEnteredOnce sync.Once
	drainReleaseOnce sync.Once

	obsMu sync.Mutex
	obs   map[string]phaseBLLMObservation
}

func newPhaseBMockOpenAIServer(t *testing.T) *phaseBMockOpenAIServer {
	s := &phaseBMockOpenAIServer{
		t:                   t,
		hotV1Entered:        make(chan struct{}),
		hotV1Release:        make(chan struct{}),
		sandboxFinalEntered: make(chan struct{}),
		sandboxFinalRelease: make(chan struct{}),
		drainEntered:        make(chan struct{}),
		drainRelease:        make(chan struct{}),
		obs:                 make(map[string]phaseBLLMObservation),
	}
	// 任一断言提前失败时自动放行所有阻塞屏障，避免 httptest.Server.Close 卡死。
	t.Cleanup(func() {
		s.releaseHotV1()
		s.releaseSandboxFinal()
		s.releaseDrain()
	})
	return s
}

func (s *phaseBMockOpenAIServer) releaseHotV1() {
	s.hotV1ReleaseOnce.Do(func() { close(s.hotV1Release) })
}

func (s *phaseBMockOpenAIServer) releaseSandboxFinal() {
	s.sandboxFinalReleaseOnce.Do(func() { close(s.sandboxFinalRelease) })
}

func (s *phaseBMockOpenAIServer) releaseDrain() {
	s.drainReleaseOnce.Do(func() { close(s.drainRelease) })
}

func (s *phaseBMockOpenAIServer) observation(key string) phaseBLLMObservation {
	s.obsMu.Lock()
	defer s.obsMu.Unlock()
	return s.obs[key]
}

type phaseBOpenAIMessage struct {
	Role       string `json:"role"`
	Content    any    `json:"content"`
	ToolCallID string `json:"tool_call_id"`
}

func (s *phaseBMockOpenAIServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ := io.ReadAll(r.Body)
		var req struct {
			Model    string                `json:"model"`
			Messages []phaseBOpenAIMessage `json:"messages"`
		}
		_ = json.Unmarshal(rawBody, &req)

		var sysPrompt, userText string
		toolResults := make(map[string]string)
		for _, m := range req.Messages {
			text := phaseBExtractMessageText(m.Content)
			switch m.Role {
			case "system":
				sysPrompt = text
			case "user":
				userText = text
			case "tool":
				toolResults[m.ToolCallID] = text
			}
		}

		s.obsMu.Lock()
		s.obs[userText] = phaseBLLMObservation{model: req.Model, systemPrompt: sysPrompt}
		s.obsMu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		switch userText {
		case "hot-reload-v1":
			s.hotV1EnteredOnce.Do(func() { close(s.hotV1Entered) })
			select {
			case <-s.hotV1Release:
			case <-r.Context().Done():
				return
			}
			phaseBWriteOpenAITextSSE(w, req.Model, "hot-v1-reply")
		case "hot-reload-v2":
			phaseBWriteOpenAITextSSE(w, req.Model, "hot-v2-reply")
		case "snapshot-check":
			phaseBWriteOpenAITextSSE(w, req.Model, "snapshot-ok")
		case "drain-in-flight":
			s.drainEnteredOnce.Do(func() { close(s.drainEntered) })
			select {
			case <-s.drainRelease:
			case <-r.Context().Done():
				return
			}
			phaseBWriteOpenAITextSSE(w, req.Model, "drain-settled-cleanly")
		case "sandbox-full-flow":
			s.handleSandboxFlow(w, r, req.Model, toolResults)
		default:
			phaseBWriteOpenAITextSSE(w, req.Model, "default-reply")
		}
	})
}

func (s *phaseBMockOpenAIServer) handleSandboxFlow(w http.ResponseWriter, r *http.Request, model string, toolResults map[string]string) {
	// Turn 0：先写入 /workspace/note.txt 并读取 Nacos 私有挂载 Skill（两者均为默认放行工具）。
	if _, hasWrite := toolResults["call_write_1"]; !hasWrite {
		phaseBWriteOpenAIToolCallsSSE(w, model, []phaseBToolCallSpec{
			{
				ID:   "call_write_1",
				Name: "write_file",
				Args: `{"path":"/workspace/note.txt","content":"hello-local-sandbox-phase-b"}`,
			},
			{
				ID:   "call_read_skill_1",
				Name: "read_file",
				Args: fmt.Sprintf(`{"path":"/skills/%s/SKILL.md"}`, phaseBSkillName),
			},
		})
		return
	}

	// Turn 1：校验首轮读取到了 Nacos Skill 标记，再调用高风险 bash（触发在线审批并产出 >30KB 内容触发 OSS 卸载）。
	if _, hasBash := toolResults["call_bash_big"]; !hasBash {
		if !strings.Contains(toolResults["call_read_skill_1"], phaseBSkillMarker) {
			s.t.Errorf("read_file(/skills/%s/SKILL.md) missing marker: %q", phaseBSkillName, toolResults["call_read_skill_1"])
		}
		cmd := fmt.Sprintf(
			`cat /workspace/note.txt && echo "" && cat /skills/%s/SKILL.md && awk 'BEGIN{for(i=0;i<900;i++) printf "OFFLOAD_ROW_%%04d: phase-b-oss-payload-0123456789abcdef\n", i}'`,
			phaseBSkillName,
		)
		argsJSON, _ := json.Marshal(map[string]any{"command": cmd})
		phaseBWriteOpenAIToolCallsSSE(w, model, []phaseBToolCallSpec{
			{ID: "call_bash_big", Name: "bash", Args: string(argsJSON)},
		})
		return
	}

	// Turn 2：从截断后的 bash 输出头部解析卸载 ref，调用 grep_offload 经真实 S3 回检卸载内容。
	if _, hasGrep := toolResults["call_grep_1"]; !hasGrep {
		ref := phaseBExtractOffloadRef(toolResults["call_bash_big"])
		if ref == "" {
			s.t.Errorf("expected offloaded ref in bash tool result, got %q", toolResults["call_bash_big"])
			phaseBWriteOpenAITextSSE(w, model, "missing-offload-ref")
			return
		}
		argsJSON, _ := json.Marshal(map[string]any{
			"ref":     ref,
			"pattern": "OFFLOAD_ROW_0500",
		})
		phaseBWriteOpenAIToolCallsSSE(w, model, []phaseBToolCallSpec{
			{ID: "call_grep_1", Name: "grep_offload", Args: string(argsJSON)},
		})
		return
	}

	// Turn 3：校验 grep_offload 命中后在屏障暂停，待 Client 2 带着 Last-Event-ID 重连后再输出终轮文本。
	if !strings.Contains(toolResults["call_grep_1"], phaseBOffloadNeedle) {
		s.t.Errorf("grep_offload result missing expected needle: %q", toolResults["call_grep_1"])
	}
	s.sandboxFinalEnteredOnce.Do(func() { close(s.sandboxFinalEntered) })
	select {
	case <-s.sandboxFinalRelease:
	case <-r.Context().Done():
		return
	}
	phaseBWriteOpenAITextSSE(w, model, "phase-b-all-verified")
}

type phaseBToolCallSpec struct {
	ID   string
	Name string
	Args string
}

func phaseBWriteOpenAITextSSE(w http.ResponseWriter, model, text string) {
	chunk := map[string]any{
		"id":      "cmpl-text",
		"object":  "chat.completion.chunk",
		"created": 1,
		"model":   model,
		"choices": []map[string]any{
			{
				"index":         0,
				"delta":         map[string]any{"role": "assistant", "content": text},
				"finish_reason": "stop",
			},
		},
	}
	usageChunk := map[string]any{
		"id":      "cmpl-text",
		"object":  "chat.completion.chunk",
		"created": 1,
		"model":   model,
		"choices": []any{},
		"usage":   map[string]any{"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
	}
	raw1, _ := json.Marshal(chunk)
	raw2, _ := json.Marshal(usageChunk)
	_, _ = fmt.Fprintf(w, "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n", raw1, raw2)
}

func phaseBWriteOpenAIToolCallsSSE(w http.ResponseWriter, model string, calls []phaseBToolCallSpec) {
	tcList := make([]map[string]any, 0, len(calls))
	for i, c := range calls {
		tcList = append(tcList, map[string]any{
			"index": i,
			"id":    c.ID,
			"type":  "function",
			"function": map[string]any{
				"name":      c.Name,
				"arguments": c.Args,
			},
		})
	}
	chunk := map[string]any{
		"id":      "cmpl-tool",
		"object":  "chat.completion.chunk",
		"created": 1,
		"model":   model,
		"choices": []map[string]any{
			{
				"index":         0,
				"delta":         map[string]any{"role": "assistant", "tool_calls": tcList},
				"finish_reason": "tool_calls",
			},
		},
	}
	usageChunk := map[string]any{
		"id":      "cmpl-tool",
		"object":  "chat.completion.chunk",
		"created": 1,
		"model":   model,
		"choices": []any{},
		"usage":   map[string]any{"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20},
	}
	raw1, _ := json.Marshal(chunk)
	raw2, _ := json.Marshal(usageChunk)
	_, _ = fmt.Fprintf(w, "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n", raw1, raw2)
}

func phaseBExtractMessageText(content any) string {
	switch v := content.(type) {
	case string:
		return v
	case []any:
		var parts []string
		for _, item := range v {
			if m, ok := item.(map[string]any); ok {
				if txt, ok := m["text"].(string); ok {
					parts = append(parts, txt)
				}
			}
		}
		return strings.Join(parts, "\n")
	default:
		return fmt.Sprint(v)
	}
}

func phaseBExtractOffloadRef(text string) string {
	const prefix = `[offloaded: ref="`
	idx := strings.Index(text, prefix)
	if idx < 0 {
		return ""
	}
	rest := text[idx+len(prefix):]
	end := strings.IndexByte(rest, '"')
	if end <= 0 {
		return ""
	}
	return rest[:end]
}

// ---- httptest Nacos 3.x Skill 仓库桩 ----

type phaseBNacosSkillEntry struct {
	version string
	zipData []byte
}

type phaseBNacosSkillServer struct {
	t *testing.T

	mu            sync.Mutex
	skills        map[string]phaseBNacosSkillEntry
	loginCalls    atomic.Int32
	detailCalls   atomic.Int32
	downloadCalls atomic.Int32
}

func newPhaseBNacosSkillServer(t *testing.T) *phaseBNacosSkillServer {
	return &phaseBNacosSkillServer{
		t:      t,
		skills: make(map[string]phaseBNacosSkillEntry),
	}
}

func (s *phaseBNacosSkillServer) Put(name, version string, files map[string]string) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for path, body := range files {
		w, err := zw.Create(path)
		if err != nil {
			s.t.Fatalf("zip create %q: %v", path, err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			s.t.Fatalf("zip write %q: %v", path, err)
		}
	}
	if err := zw.Close(); err != nil {
		s.t.Fatalf("zip close: %v", err)
	}
	s.mu.Lock()
	s.skills[name] = phaseBNacosSkillEntry{version: version, zipData: buf.Bytes()}
	s.mu.Unlock()
}

func (s *phaseBNacosSkillServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v1/auth/login":
			s.loginCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"accessToken": "phase-b-nacos-token",
				"tokenTtl":    3600,
			})
		case "/nacos/v3/ai/skill/detail":
			if r.URL.Query().Get("accessToken") != "phase-b-nacos-token" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			s.detailCalls.Add(1)
			name := r.URL.Query().Get("name")
			s.mu.Lock()
			entry, ok := s.skills[name]
			s.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{"version": entry.version},
			})
		case "/nacos/v3/ai/skill/download":
			if r.URL.Query().Get("accessToken") != "phase-b-nacos-token" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			s.downloadCalls.Add(1)
			name := r.URL.Query().Get("name")
			s.mu.Lock()
			entry, ok := s.skills[name]
			s.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/zip")
			_, _ = w.Write(entry.zipData)
		default:
			http.NotFound(w, r)
		}
	})
}

// ---- httptest S3 兼容对象存储桩（Path-Style PUT / GET / ListObjectsV2 / DeleteObjects） ----

type phaseBFakeS3Server struct {
	mu          sync.Mutex
	bucket      string
	objects     map[string][]byte
	putCalls    atomic.Int32
	getCalls    atomic.Int32
	deleteCalls atomic.Int32
}

func newPhaseBFakeS3Server(bucket string) *phaseBFakeS3Server {
	return &phaseBFakeS3Server{
		bucket:  bucket,
		objects: make(map[string][]byte),
	}
}

func (s *phaseBFakeS3Server) object(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.objects[key]
	if !ok {
		return nil, false
	}
	return bytes.Clone(v), true
}

func (s *phaseBFakeS3Server) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.objects))
	for k := range s.objects {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (s *phaseBFakeS3Server) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/")
		var key string
		switch {
		case path == s.bucket:
			key = ""
		case strings.HasPrefix(path, s.bucket+"/"):
			key = strings.TrimPrefix(path, s.bucket+"/")
		default:
			http.Error(w, "bucket not found", http.StatusNotFound)
			return
		}

		switch {
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			s.handleListV2(w, r)
		case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
			s.handleDeleteObjects(w, r)
		case r.Method == http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			s.putCalls.Add(1)
			s.mu.Lock()
			s.objects[key] = body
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
				_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>not found</Message></Error>`)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

func (s *phaseBFakeS3Server) handleListV2(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	s.mu.Lock()
	var keys []string
	sizes := make(map[string]int)
	for k, v := range s.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
			sizes[k] = len(v)
		}
	}
	s.mu.Unlock()
	sort.Strings(keys)

	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	fmt.Fprintf(&buf, `<Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>`,
		s.bucket, prefix, len(keys))
	for _, k := range keys {
		fmt.Fprintf(&buf, `<Contents><Key>%s</Key><Size>%d</Size></Contents>`, k, sizes[k])
	}
	buf.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

func (s *phaseBFakeS3Server) handleDeleteObjects(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	// 强校验 Content-MD5，确保生产适配器兼容七牛云/MinIO/OSS 批量删除协议。
	sum := md5.Sum(raw)
	if r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(sum[:]) {
		http.Error(w, "bad Content-MD5", http.StatusBadRequest)
		return
	}
	var req struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	if err := xml.Unmarshal(raw, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.deleteCalls.Add(1)
	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	s.mu.Lock()
	for _, obj := range req.Objects {
		delete(s.objects, obj.Key)
		fmt.Fprintf(&buf, `<Deleted><Key>%s</Key></Deleted>`, obj.Key)
	}
	s.mu.Unlock()
	buf.WriteString(`</DeleteResult>`)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

// ---- Nacos Config 内存客户端桩（支持热推与冷启动故障注入） ----

type phaseBNacosConfigClient struct {
	mu        sync.Mutex
	failGet   bool
	data      map[string]string
	listeners map[string]func(string)
}

func newPhaseBNacosConfigClient() *phaseBNacosConfigClient {
	return &phaseBNacosConfigClient{
		data:      make(map[string]string),
		listeners: make(map[string]func(string)),
	}
}

func (c *phaseBNacosConfigClient) key(ns, g, d string) string { return ns + "|" + g + "|" + d }

func (c *phaseBNacosConfigClient) SetFailGet(fail bool) {
	c.mu.Lock()
	c.failGet = fail
	c.mu.Unlock()
}

func (c *phaseBNacosConfigClient) Set(ns, g, d, v string) {
	c.mu.Lock()
	c.data[c.key(ns, g, d)] = v
	c.mu.Unlock()
}

func (c *phaseBNacosConfigClient) Push(ns, g, d, v string) {
	k := c.key(ns, g, d)
	c.mu.Lock()
	c.data[k] = v
	cb := c.listeners[k]
	c.mu.Unlock()
	if cb != nil {
		cb(v)
	}
}

func (c *phaseBNacosConfigClient) GetConfig(_ context.Context, ns, g, d string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failGet {
		return "", errors.New("nacos unreachable")
	}
	v, ok := c.data[c.key(ns, g, d)]
	if !ok {
		return "", errors.New("nacos config not found")
	}
	return v, nil
}

func (c *phaseBNacosConfigClient) ListenConfig(_ context.Context, ns, g, d string, cb func(string)) error {
	c.mu.Lock()
	c.listeners[c.key(ns, g, d)] = cb
	c.mu.Unlock()
	return nil
}

func (c *phaseBNacosConfigClient) CancelListenConfig(_ context.Context, ns, g, d string) error {
	c.mu.Lock()
	delete(c.listeners, c.key(ns, g, d))
	c.mu.Unlock()
	return nil
}

// ---- 全功能内存 PlatformStore（支撑跨重启持久化快照、业务/配置/会话/审批闭环） ----

type phaseBPlatformStore struct {
	mu           sync.Mutex
	apps         map[string]storage.App
	configs      map[string]map[int64]storage.AppConfig
	snapshots    map[string]storage.AppSnapshot
	sessions     map[string]storage.SessionRecord
	runs         map[string]storage.RunRecord
	dailyUsage   map[string]int64
	usageLogs    []storage.UsageLog
	approvalLogs []storage.ApprovalLog
	nextConfigID int64
	sessionMem   store.Factory
}

func newPhaseBPlatformStore() *phaseBPlatformStore {
	return &phaseBPlatformStore{
		apps:       make(map[string]storage.App),
		configs:    make(map[string]map[int64]storage.AppConfig),
		snapshots:  make(map[string]storage.AppSnapshot),
		sessions:   make(map[string]storage.SessionRecord),
		runs:       make(map[string]storage.RunRecord),
		dailyUsage: make(map[string]int64),
		sessionMem: memory.NewFactory(),
	}
}

func (s *phaseBPlatformStore) sessionStoreProvider() storage.SessionStoreProvider {
	return phaseBSessionStoreProvider{persistent: s.sessionMem}
}

type phaseBSessionStoreProvider struct {
	persistent store.Factory
}

func (p phaseBSessionStoreProvider) ForRun(ephemeral bool) store.Factory {
	if ephemeral {
		return memory.NewFactory()
	}
	return p.persistent
}

func (s *phaseBPlatformStore) hasApprovalDecision(toolCallID string, decision storage.ApprovalDecision) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range s.approvalLogs {
		if entry.ToolCallID == toolCallID && entry.Decision == decision {
			return true
		}
	}
	return false
}

func (s *phaseBPlatformStore) Ping(context.Context) error { return nil }
func (s *phaseBPlatformStore) Close() error               { return nil }

func (s *phaseBPlatformStore) CreateApp(_ context.Context, app storage.App) (storage.AppView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.apps[app.AppID]; exists {
		return storage.AppView{}, storage.ErrAlreadyExists
	}
	s.apps[app.AppID] = app
	return storage.BuildAppView(app), nil
}

func (s *phaseBPlatformStore) GetApp(_ context.Context, appID string) (storage.App, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return storage.App{}, storage.ErrNotFound
	}
	return app, nil
}

func (s *phaseBPlatformStore) GetAppByTokenHash(_ context.Context, tokenHash string) (storage.App, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, app := range s.apps {
		if app.TokenHash == tokenHash {
			return app, nil
		}
	}
	return storage.App{}, storage.ErrNotFound
}

func (s *phaseBPlatformStore) ListActiveApps(context.Context) ([]storage.App, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []storage.App
	for _, app := range s.apps {
		if app.Status == storage.AppStatusActive {
			out = append(out, app)
		}
	}
	return out, nil
}

func (s *phaseBPlatformStore) ListApps(_ context.Context, filter storage.AppFilter) ([]storage.AppView, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var matched []storage.App
	for _, app := range s.apps {
		if filter.Status != nil && app.Status != *filter.Status {
			continue
		}
		matched = append(matched, app)
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].AppID < matched[j].AppID })
	total := len(matched)
	page, pageSize := filter.Page, filter.PageSize
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	start := (page - 1) * pageSize
	if start >= total {
		return []storage.AppView{}, total, nil
	}
	end := min(start+pageSize, total)
	out := make([]storage.AppView, 0, end-start)
	for _, app := range matched[start:end] {
		out = append(out, storage.BuildAppView(app))
	}
	return out, total, nil
}

func (s *phaseBPlatformStore) PatchApp(_ context.Context, appID string, patch storage.AppPatch) (storage.AppView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return storage.AppView{}, storage.ErrNotFound
	}
	if patch.Status != nil {
		app.Status = *patch.Status
	}
	app.UpdatedAt = patch.UpdatedAt
	s.apps[appID] = app
	return storage.BuildAppView(app), nil
}

func (s *phaseBPlatformStore) RotateAppToken(_ context.Context, appID, newHash string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return storage.ErrNotFound
	}
	app.TokenHash = newHash
	app.UpdatedAt = at
	s.apps[appID] = app
	return nil
}

func (s *phaseBPlatformStore) CreateConfig(_ context.Context, cfg storage.AppConfig) (storage.AppConfigSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextConfigID++
	cfg.ID = s.nextConfigID
	if s.configs[cfg.AppID] == nil {
		s.configs[cfg.AppID] = make(map[int64]storage.AppConfig)
	}
	s.configs[cfg.AppID][cfg.ID] = cfg
	return storage.AppConfigSummary{
		ID:             cfg.ID,
		Name:           cfg.Name,
		ConfigMode:     cfg.ConfigMode,
		NacosNamespace: cfg.NacosNamespace,
		NacosGroup:     cfg.NacosGroup,
		NacosDataID:    cfg.NacosDataID,
		CreatedAt:      cfg.CreatedAt,
	}, nil
}

func (s *phaseBPlatformStore) GetConfig(_ context.Context, appID string, id int64) (storage.AppConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg, ok := s.configs[appID][id]
	if !ok {
		return storage.AppConfig{}, storage.ErrNotFound
	}
	return cfg, nil
}

func (s *phaseBPlatformStore) ListConfigs(_ context.Context, appID string, page, pageSize int) ([]storage.AppConfigSummary, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []storage.AppConfig
	for _, cfg := range s.configs[appID] {
		list = append(list, cfg)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID > list[j].ID })
	total := len(list)
	start := (page - 1) * pageSize
	if start >= total {
		return []storage.AppConfigSummary{}, total, nil
	}
	end := min(start+pageSize, total)
	out := make([]storage.AppConfigSummary, 0, end-start)
	for _, cfg := range list[start:end] {
		out = append(out, storage.AppConfigSummary{
			ID:             cfg.ID,
			Name:           cfg.Name,
			ConfigMode:     cfg.ConfigMode,
			NacosNamespace: cfg.NacosNamespace,
			NacosGroup:     cfg.NacosGroup,
			NacosDataID:    cfg.NacosDataID,
			CreatedAt:      cfg.CreatedAt,
		})
	}
	return out, total, nil
}

func (s *phaseBPlatformStore) SetActiveConfig(_ context.Context, appID string, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return storage.ErrNotFound
	}
	v := id
	app.ActiveConfigID = &v
	s.apps[appID] = app
	return nil
}

func (s *phaseBPlatformStore) GetSnapshot(_ context.Context, appID string) (storage.AppSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap, ok := s.snapshots[appID]
	if !ok {
		return storage.AppSnapshot{}, storage.ErrNotFound
	}
	return snap, nil
}

func (s *phaseBPlatformStore) UpsertSnapshot(_ context.Context, snap storage.AppSnapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshots[snap.AppID] = snap
	return nil
}

func (s *phaseBPlatformStore) GetOrCreateSandboxAccount(context.Context, string, string, func(context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error) {
	return storage.SandboxAccount{}, storage.ErrNotImplemented
}
func (s *phaseBPlatformStore) TouchSandboxAccount(context.Context, string, time.Time) error {
	return nil
}
func (s *phaseBPlatformStore) ListStaleSandboxAccounts(context.Context, time.Time) ([]storage.SandboxAccount, error) {
	return nil, nil
}
func (s *phaseBPlatformStore) DeleteSandboxAccount(context.Context, string) error { return nil }

func (s *phaseBPlatformStore) CreatePersistentSession(ctx context.Context, rec storage.SessionRecord, header store.SessionHeader) (storage.SessionView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.sessionMem.Create(ctx, header)
	if err != nil {
		return storage.SessionView{}, err
	}
	_ = st.Close()
	s.sessions[rec.SessionID] = rec
	u := rec.UpdatedAt
	return storage.SessionView{
		SessionID: rec.SessionID,
		AgentID:   rec.AgentID,
		Title:     rec.Title,
		Status:    rec.Status,
		CreatedAt: rec.CreatedAt,
		UpdatedAt: &u,
	}, nil
}

func (s *phaseBPlatformStore) GetSession(_ context.Context, appID, userID, sessionID string) (storage.SessionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return storage.SessionRecord{}, storage.ErrNotFound
	}
	if rec.AppID != appID || rec.UserID != userID {
		return storage.SessionRecord{}, storage.ErrForbidden
	}
	return rec, nil
}

func (s *phaseBPlatformStore) ListSessions(_ context.Context, appID, userID string, status storage.SessionStatus, page, pageSize int) ([]storage.SessionView, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var matched []storage.SessionRecord
	for _, rec := range s.sessions {
		if rec.AppID == appID && rec.UserID == userID && rec.Status == status {
			matched = append(matched, rec)
		}
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].UpdatedAt.After(matched[j].UpdatedAt) })
	total := len(matched)
	start := (page - 1) * pageSize
	if start >= total {
		return []storage.SessionView{}, total, nil
	}
	end := min(start+pageSize, total)
	out := make([]storage.SessionView, 0, end-start)
	for _, r := range matched[start:end] {
		u := r.UpdatedAt
		out = append(out, storage.SessionView{
			SessionID: r.SessionID,
			AgentID:   r.AgentID,
			Title:     r.Title,
			Status:    r.Status,
			CreatedAt: r.CreatedAt,
			UpdatedAt: &u,
		})
	}
	return out, total, nil
}

func (s *phaseBPlatformStore) ArchiveSession(_ context.Context, appID, userID, sessionID string, at time.Time) (storage.SessionView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return storage.SessionView{}, storage.ErrNotFound
	}
	if rec.AppID != appID || rec.UserID != userID {
		return storage.SessionView{}, storage.ErrForbidden
	}
	rec.Status = storage.SessionStatusArchived
	rec.UpdatedAt = at
	s.sessions[sessionID] = rec
	u := rec.UpdatedAt
	return storage.SessionView{
		SessionID: rec.SessionID,
		AgentID:   rec.AgentID,
		Title:     rec.Title,
		Status:    rec.Status,
		CreatedAt: rec.CreatedAt,
		UpdatedAt: &u,
	}, nil
}

func (s *phaseBPlatformStore) TouchSession(_ context.Context, sessionID string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.sessions[sessionID]; ok {
		rec.UpdatedAt = at
		s.sessions[sessionID] = rec
	}
	return nil
}

func (s *phaseBPlatformStore) CreateRun(_ context.Context, run storage.RunRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs[run.RunID] = run
	return nil
}

func (s *phaseBPlatformStore) FinishRun(_ context.Context, runID string, fin storage.RunFinish) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.runs[runID]
	rec.Status = fin.Status
	rec.StopReason = fin.StopReason
	rec.ErrorMessage = fin.ErrorMessage
	rec.TokenUsage = fin.TokenUsage
	rec.SettledAt = &fin.SettledAt
	s.runs[runID] = rec
	return nil
}

func (s *phaseBPlatformStore) ConvergeStaleRuns(context.Context, string, time.Time) (int64, error) {
	return 0, nil
}

func (s *phaseBPlatformStore) GetDailyUsage(_ context.Context, appID, statDate string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dailyUsage[appID+"|"+statDate], nil
}

func (s *phaseBPlatformStore) AddDailyUsage(_ context.Context, appID, statDate string, delta int64, _ time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := appID + "|" + statDate
	s.dailyUsage[key] += delta
	return s.dailyUsage[key], nil
}

func (s *phaseBPlatformStore) AppendUsageLog(_ context.Context, log storage.UsageLog) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.usageLogs = append(s.usageLogs, log)
	return nil
}

func (s *phaseBPlatformStore) AppendApprovalLog(_ context.Context, log storage.ApprovalLog) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.approvalLogs = append(s.approvalLogs, log)
	return nil
}
