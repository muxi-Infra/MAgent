package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/session"
)

type fakeObjectClient struct {
	mu      sync.Mutex
	objects map[string][]byte

	putErr        error
	getErr        error
	listErr       error
	deleteErr     error
	listCalls     int
	deleteBatches [][]string
	stallToken    bool
	blockGetCh    chan struct{}
	onGetBody     func(key string, data []byte) io.ReadCloser
}

func newFakeObjectClient() *fakeObjectClient {
	return &fakeObjectClient{
		objects: make(map[string][]byte),
	}
}

func (f *fakeObjectClient) PutObject(ctx context.Context, key string, body io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	err := f.putErr
	f.mu.Unlock()
	if err != nil {
		return err
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	if int64(len(data)) != size {
		return fmt.Errorf("size mismatch: got %d, declared %d", len(data), size)
	}
	f.mu.Lock()
	f.objects[key] = data
	f.mu.Unlock()
	return nil
}

func (f *fakeObjectClient) GetObject(ctx context.Context, key string) (io.ReadCloser, error) {
	f.mu.Lock()
	blockCh := f.blockGetCh
	getErr := f.getErr
	data, ok := f.objects[key]
	customBody := f.onGetBody
	f.mu.Unlock()

	if blockCh != nil {
		select {
		case <-blockCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if getErr != nil {
		return nil, getErr
	}
	if !ok {
		return nil, ErrNotFound
	}
	cloned := bytes.Clone(data)
	if customBody != nil {
		return customBody(key, cloned), nil
	}
	return io.NopCloser(bytes.NewReader(cloned)), nil
}

func (f *fakeObjectClient) ListKeysPage(ctx context.Context, prefix, continuationToken string, maxKeys int) (ListKeysResult, error) {
	if err := ctx.Err(); err != nil {
		return ListKeysResult{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	if f.listErr != nil {
		return ListKeysResult{}, f.listErr
	}
	if maxKeys <= 0 {
		maxKeys = 1000
	}

	var matched []string
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) {
			matched = append(matched, k)
		}
	}
	sort.Strings(matched)

	start := 0
	if continuationToken != "" {
		// 游标表示上一页最后一个 key，从严格大于该 key 的位置继续（兼容边删边列举）。
		start = sort.Search(len(matched), func(i int) bool {
			return matched[i] > continuationToken
		})
	}
	if start >= len(matched) {
		return ListKeysResult{}, nil
	}
	end := min(start+maxKeys, len(matched))
	page := slices.Clone(matched[start:end])
	truncated := end < len(matched)
	nextToken := ""
	if truncated {
		if f.stallToken {
			nextToken = continuationToken
		} else {
			nextToken = page[len(page)-1]
		}
	}
	return ListKeysResult{
		Keys:                  page,
		NextContinuationToken: nextToken,
		IsTruncated:           truncated,
	}, nil
}

func (f *fakeObjectClient) DeleteKeys(ctx context.Context, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteBatches = append(f.deleteBatches, slices.Clone(keys))
	if f.deleteErr != nil {
		return f.deleteErr
	}
	for _, k := range keys {
		delete(f.objects, k)
	}
	return nil
}

type trackingReadCloser struct {
	r         io.Reader
	bytesRead int
	closed    bool
}

func (t *trackingReadCloser) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	t.bytesRead += n
	return n, err
}

func (t *trackingReadCloser) Close() error {
	t.closed = true
	return nil
}

func TestOffloadRepoSaveReadSearchReadRawAndKeyNormalization(t *testing.T) {
	ctx := context.Background()
	fake := newFakeObjectClient()
	repo, err := NewOffloadRepo(fake, "/offload/prod/")
	if err != nil {
		t.Fatalf("NewOffloadRepo failed: %v", err)
	}

	scoped := repo.ForSession("app-1", "sess_01")
	searcher, ok := scoped.(session.OffloadSearcher)
	if !ok {
		t.Fatal("scopedOffloadStore must implement session.OffloadSearcher")
	}
	rawReader, ok := scoped.(session.OffloadRawReader)
	if !ok {
		t.Fatal("scopedOffloadStore must implement session.OffloadRawReader")
	}

	content := "alpha line 1\nbeta error: timeout\ngamma line 3\ndelta error: retry\n"
	ref, err := scoped.Save(ctx, "sess_01", "call_abc-1.2", content)
	if err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	// 返回逻辑键必须严格为 <app_id>/<session_id>/<tool_call_id>，不得暴露物理 prefix 或 URL。
	if ref != "app-1/sess_01/call_abc-1.2" {
		t.Fatalf("unexpected logical ref: %q", ref)
	}
	// 底层物理键应拼接规范化后的 prefix。
	if _, exists := fake.objects["offload/prod/app-1/sess_01/call_abc-1.2"]; !exists {
		t.Fatalf("physical object missing, keys=%v", fake.objects)
	}

	// ReadRaw 返回精确原始字节。
	raw, err := rawReader.ReadRaw(ctx, ref)
	if err != nil {
		t.Fatalf("ReadRaw failed: %v", err)
	}
	if string(raw) != content {
		t.Fatalf("ReadRaw mismatch: got %q, want %q", string(raw), content)
	}

	// Read 分页读取（未到 EOF 应提示 next_offset，到 EOF 应返回精确 total_lines）。
	page1, err := scoped.Read(ctx, ref, 1, 2)
	if err != nil {
		t.Fatalf("Read page1 failed: %v", err)
	}
	if !strings.Contains(page1, "[lines 1-2]") || !strings.Contains(page1, "alpha line 1\nbeta error: timeout") || !strings.Contains(page1, "next_offset=3") {
		t.Fatalf("unexpected page1 output:\n%s", page1)
	}
	page2, err := scoped.Read(ctx, ref, 3, 10)
	if err != nil {
		t.Fatalf("Read page2 failed: %v", err)
	}
	if !strings.Contains(page2, "[lines 3-4 of 4]") || !strings.Contains(page2, "gamma line 3\ndelta error: retry") || strings.Contains(page2, "next_offset") {
		t.Fatalf("unexpected page2 output:\n%s", page2)
	}
	oob, err := scoped.Read(ctx, ref, 10, 5)
	if err != nil {
		t.Fatalf("Read oob failed: %v", err)
	}
	if !strings.Contains(oob, "requested offset=10, total_lines=4") {
		t.Fatalf("unexpected oob output: %s", oob)
	}

	// Search 匹配、无匹配、非法正则与空 pattern。
	found, err := searcher.Search(ctx, ref, "error:", 10)
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if !strings.Contains(found, "[matches 1-2 of 2") || !strings.Contains(found, "L2: beta error: timeout") || !strings.Contains(found, "L4: delta error: retry") {
		t.Fatalf("unexpected search output:\n%s", found)
	}
	notFound, err := searcher.Search(ctx, ref, "nonexistent", 10)
	if err != nil || !strings.Contains(notFound, "no matches found") {
		t.Fatalf("unexpected no-match search: (%q, %v)", notFound, err)
	}
	if _, err := searcher.Search(ctx, ref, "  ", 10); err == nil {
		t.Fatal("expected error for empty search pattern")
	}
	if _, err := searcher.Search(ctx, ref, "[invalid", 10); err == nil {
		t.Fatal("expected error for invalid regex pattern")
	}
	if _, err := searcher.Search(ctx, ref, strings.Repeat("a", maxOffloadSearchPatternBytes+1), 10); err == nil {
		t.Fatal("expected error for overly long search pattern")
	}

	// 特殊字符 tool_call_id 清洗且防碰撞（call:1 与 call/1 不可互相覆盖），空 tool_call_id 自动生成合法段。
	refColon, err := scoped.Save(ctx, "sess_01", "call:1", "from-colon")
	if err != nil {
		t.Fatalf("Save special colon toolCallID failed: %v", err)
	}
	refSlash, err := scoped.Save(ctx, "sess_01", "call/1", "from-slash")
	if err != nil {
		t.Fatalf("Save special slash toolCallID failed: %v", err)
	}
	refDotDot, err := scoped.Save(ctx, "sess_01", "..", "from-dotdot")
	if err != nil {
		t.Fatalf("Save dotdot toolCallID failed: %v", err)
	}
	refEmpty, err := scoped.Save(ctx, "sess_01", "", "from-empty")
	if err != nil {
		t.Fatalf("Save empty toolCallID failed: %v", err)
	}
	if refColon == refSlash {
		t.Fatalf("sanitized toolCallIDs collided: %q", refColon)
	}
	for _, pair := range [][2]string{
		{refColon, "from-colon"},
		{refSlash, "from-slash"},
		{refDotDot, "from-dotdot"},
		{refEmpty, "from-empty"},
	} {
		got, err := rawReader.ReadRaw(ctx, pair[0])
		if err != nil || string(got) != pair[1] {
			t.Fatalf("roundtrip %q = (%q, %v), want %q", pair[0], string(got), err, pair[1])
		}
	}
}

func TestOffloadRepoCrossTenantAndTraversalDenied(t *testing.T) {
	ctx := context.Background()
	fake := newFakeObjectClient()
	repo, err := NewOffloadRepo(fake, "offload")
	if err != nil {
		t.Fatalf("NewOffloadRepo failed: %v", err)
	}

	// 预置不同租户、不同会话与同前缀会话（s1 vs s10）的卸载对象。
	for _, rec := range [][3]string{
		{"app-1", "s1", "secret-app1-s1"},
		{"app-1", "s10", "secret-app1-s10"},
		{"app-2", "s1", "secret-app2-s1"},
	} {
		st := repo.ForSession(rec[0], rec[1])
		if _, err := st.Save(ctx, rec[1], "tc1", rec[2]); err != nil {
			t.Fatalf("seed Save %v failed: %v", rec, err)
		}
	}

	scoped := repo.ForSession("app-1", "s1")
	searcher := scoped.(session.OffloadSearcher)
	rawReader := scoped.(session.OffloadRawReader)

	// Save 时传入与绑定不匹配的 sessionID（含空白或控制字符）必须拒绝。
	for _, badSession := range []string{"s2", "   ", " s1\n", "\ts1"} {
		if _, err := scoped.Save(ctx, badSession, "tc2", "data"); !errors.Is(err, ErrOffloadAccessDenied) {
			t.Fatalf("Save mismatched sessionID %q = %v, want ErrOffloadAccessDenied", badSession, err)
		}
	}

	// 所有非法或越权 ref 必须在 Read / Search / ReadRaw 全部被拒绝。
	deniedRefs := []string{
		"",
		"   ",
		"app-2/s1/tc1",
		"app-1/s10/tc1",
		"app-1/s2/tc1",
		"app-1/s1/../s10/tc1",
		"app-1/s1/..",
		"app-1/s1/.",
		"app-1/s1/sub/tc1",
		"app-1/s1/tc1\\..\\tc2",
		"/app-1/s1/tc1",
		"offload/app-1/s1/tc1",
		"http://oss.internal/app-1/s1/tc1",
		"oss://bucket/app-1/s1/tc1",
		"app-1/s1/%2e%2e",
		"app-1/s1/tc 1",
		"app-1/s1/",
	}
	for _, bad := range deniedRefs {
		if _, err := scoped.Read(ctx, bad, 1, 10); !errors.Is(err, ErrOffloadAccessDenied) {
			t.Errorf("Read(%q) = %v, want ErrOffloadAccessDenied", bad, err)
		}
		if _, err := searcher.Search(ctx, bad, "secret", 10); !errors.Is(err, ErrOffloadAccessDenied) {
			t.Errorf("Search(%q) = %v, want ErrOffloadAccessDenied", bad, err)
		}
		if _, err := rawReader.ReadRaw(ctx, bad); !errors.Is(err, ErrOffloadAccessDenied) {
			t.Errorf("ReadRaw(%q) = %v, want ErrOffloadAccessDenied", bad, err)
		}
	}

	// 非法 scope（空、含斜杠、含 ..、含首尾空白或控制字符）同样 fail-closed。
	for _, badScope := range [][2]string{
		{"", "s1"},
		{"app-1", ""},
		{"app/1", "s1"},
		{"app-1", "../s2"},
		{"..", "s1"},
		{"app-1\n", "s1"},
		{" app-1 ", "s1"},
		{"app-1", "s1\t"},
	} {
		s := repo.ForSession(badScope[0], badScope[1])
		if _, err := s.Save(ctx, badScope[1], "tc1", "data"); !errors.Is(err, ErrOffloadAccessDenied) {
			t.Errorf("Save with bad scope %v = %v, want ErrOffloadAccessDenied", badScope, err)
		}
		if _, err := s.Read(ctx, "app-1/s1/tc1", 1, 10); !errors.Is(err, ErrOffloadAccessDenied) {
			t.Errorf("Read with bad scope %v = %v, want ErrOffloadAccessDenied", badScope, err)
		}
		if _, err := s.(session.OffloadSearcher).Search(ctx, "app-1/s1/tc1", "a", 5); !errors.Is(err, ErrOffloadAccessDenied) {
			t.Errorf("Search with bad scope %v = %v, want ErrOffloadAccessDenied", badScope, err)
		}
		if _, err := s.(session.OffloadRawReader).ReadRaw(ctx, "app-1/s1/tc1"); !errors.Is(err, ErrOffloadAccessDenied) {
			t.Errorf("ReadRaw with bad scope %v = %v, want ErrOffloadAccessDenied", badScope, err)
		}
	}
}

func TestOffloadRepoLargeObjectProtectionsAndStreamingBounds(t *testing.T) {
	ctx := context.Background()
	fake := newFakeObjectClient()
	repo, err := NewOffloadRepo(fake, "offload", WithOffloadTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("NewOffloadRepo failed: %v", err)
	}
	// 用可控小上限测试超长单行、流式早停与字节硬上限，避免单测构造几十 MiB 数据。
	repo.maxObjectBytes = 64 << 10 // 64 KiB
	repo.maxScanBytes = 32 << 10   // 32 KiB
	repo.maxLineBytes = 4 << 10    // 4 KiB

	scoped := repo.ForSession("app-1", "s1")
	searcher := scoped.(session.OffloadSearcher)
	rawReader := scoped.(session.OffloadRawReader)

	// 1. Save 超过 maxObjectBytes 必须返回 ErrOffloadTooLarge。
	if _, err := scoped.Save(ctx, "s1", "too-big", strings.Repeat("x", (64<<10)+1)); !errors.Is(err, ErrOffloadTooLarge) {
		t.Fatalf("Save oversized = %v, want ErrOffloadTooLarge", err)
	}

	// 2. ReadRaw 遇到 OSS 中超过 maxObjectBytes 的对象必须返回 ErrOffloadTooLarge（不无界读入内存）。
	fake.objects["offload/app-1/s1/huge_raw"] = bytes.Repeat([]byte("a"), (64<<10)+100)
	if _, err := rawReader.ReadRaw(ctx, "app-1/s1/huge_raw"); !errors.Is(err, ErrOffloadTooLarge) {
		t.Fatalf("ReadRaw oversized = %v, want ErrOffloadTooLarge", err)
	}

	// 3. 超长单行（含中文多字节 UTF-8，超过 maxLineBytes=4KiB）不应报错，且按 UTF-8 边界安全截断并继续读取后续行。
	longLine := strings.Repeat("中", 2000) // 6000 bytes > 4096 bytes
	multi := longLine + "\nsecond-line-ok\n"
	refLong, err := scoped.Save(ctx, "s1", "long_line", multi)
	if err != nil {
		t.Fatalf("Save longLine failed: %v", err)
	}
	outLong, err := scoped.Read(ctx, refLong, 1, 5)
	if err != nil {
		t.Fatalf("Read longLine failed: %v", err)
	}
	if !utf8.ValidString(outLong) {
		t.Fatal("Read output contains invalid UTF-8 after bounded line truncation")
	}
	if !strings.Contains(outLong, "second-line-ok") || !strings.Contains(outLong, "[lines 1-2 of 2]") {
		t.Fatalf("expected second line intact after oversized line, got:\n%s", outLong)
	}

	// 4. Read 流式早停：对象 50 KiB，只读前 2 行时读取字节应远小于完整对象，且关闭响应流。
	var lines50KB strings.Builder
	for i := 1; i <= 500; i++ {
		fmt.Fprintf(&lines50KB, "line-%04d %s\n", i, strings.Repeat("z", 90))
	}
	refBig, err := scoped.Save(ctx, "s1", "big_lines", lines50KB.String())
	if err != nil {
		t.Fatalf("Save big_lines failed: %v", err)
	}
	var tracker *trackingReadCloser
	fake.onGetBody = func(_ string, data []byte) io.ReadCloser {
		tracker = &trackingReadCloser{r: bytes.NewReader(data)}
		return tracker
	}
	earlyOut, err := scoped.Read(ctx, refBig, 1, 2)
	if err != nil {
		t.Fatalf("Read early stop failed: %v", err)
	}
	if !strings.Contains(earlyOut, "[lines 1-2]") || !strings.Contains(earlyOut, "next_offset=3") {
		t.Fatalf("unexpected early read output:\n%s", earlyOut)
	}
	if tracker == nil || !tracker.closed {
		t.Fatal("expected GetObject response body to be closed")
	}
	if tracker.bytesRead >= len(lines50KB.String()) {
		t.Fatalf("Read did not stop early: read %d of %d bytes", tracker.bytesRead, len(lines50KB.String()))
	}

	// 5. Search 流式早停（达到 maxMatches）验证未读完整对象且关闭流，以及扫描上限不丢弃 bufio 预读缓冲内的有效行。
	var searchTracker *trackingReadCloser
	fake.onGetBody = func(_ string, data []byte) io.ReadCloser {
		searchTracker = &trackingReadCloser{r: bytes.NewReader(data)}
		return searchTracker
	}
	matchEarly, err := searcher.Search(ctx, refBig, "line-00", 3)
	if err != nil {
		t.Fatalf("Search early stop failed: %v", err)
	}
	if !strings.Contains(matchEarly, "[matches 1-3") || !strings.Contains(matchEarly, "more matches may exist") {
		t.Fatalf("unexpected early search output:\n%s", matchEarly)
	}
	if searchTracker == nil || !searchTracker.closed {
		t.Fatal("expected Search GetObject response body to be closed")
	}
	if searchTracker.bytesRead >= len(lines50KB.String()) {
		t.Fatalf("Search did not stop early: read %d of %d bytes", searchTracker.bytesRead, len(lines50KB.String()))
	}
	fake.onGetBody = nil

	// 回归测试：当 maxScanBytes (20 KiB) 非 16 KiB 缓冲整数倍且对象 > maxScanBytes 时，
	// 落在 [maxScanBytes-16KiB, maxScanBytes] 区间（约 18 KiB 处）的匹配行绝不能因 bufio 预读耗尽 lr.N 而被丢弃。
	repo.maxScanBytes = 20 << 10
	var prefetchPayload strings.Builder
	for prefetchPayload.Len() < 18<<10 {
		prefetchPayload.WriteString("padding-row-0123456789abcdefghijklmnopqrstuvwxyz\n")
	}
	prefetchPayload.WriteString("MATCH_NEAR_SCAN_BOUNDARY=YES\n")
	for prefetchPayload.Len() < 30<<10 {
		prefetchPayload.WriteString("trailing-row-0123456789abcdefghijklmnopqrstuvwxyz\n")
	}
	refPrefetch, err := scoped.Save(ctx, "s1", "prefetch_boundary", prefetchPayload.String())
	if err != nil {
		t.Fatalf("Save prefetch_boundary failed: %v", err)
	}
	prefetchOut, err := searcher.Search(ctx, refPrefetch, "MATCH_NEAR_SCAN_BOUNDARY", 10)
	if err != nil {
		t.Fatalf("Search prefetch_boundary failed: %v", err)
	}
	if !strings.Contains(prefetchOut, "MATCH_NEAR_SCAN_BOUNDARY=YES") || !strings.Contains(prefetchOut, "scan truncated at byte limit") {
		t.Fatalf("expected match near scan boundary plus truncation notice, got:\n%s", prefetchOut)
	}

	// 扫描满上限仍无匹配时应提示改用 stage_offload。
	repo.maxScanBytes = 32 << 10
	scanLimited, err := searcher.Search(ctx, refBig, "never-matches-anything", 10)
	if err != nil {
		t.Fatalf("Search scan limit failed: %v", err)
	}
	if !strings.Contains(scanLimited, "scan truncated at byte limit") || !strings.Contains(scanLimited, "stage_offload") {
		t.Fatalf("expected scan limit notice, got:\n%s", scanLimited)
	}

	// 6. Read / Search 触达 15,488 runes 字符预算时的截断、分页续读与早停。
	repo.maxLineBytes = 32 << 10
	var budgetPayload strings.Builder
	for i := 1; i <= 10; i++ {
		fmt.Fprintf(&budgetPayload, "budget-hit-%02d %s\n", i, strings.Repeat("b", 4000))
	}
	refBudget, err := scoped.Save(ctx, "s1", "budget_cap", budgetPayload.String())
	if err != nil {
		t.Fatalf("Save budget_cap failed: %v", err)
	}
	readBudgetOut, err := scoped.Read(ctx, refBudget, 1, 200)
	if err != nil {
		t.Fatalf("Read budget_cap failed: %v", err)
	}
	if !strings.Contains(readBudgetOut, "...(line truncated)") || !strings.Contains(readBudgetOut, "next_offset=") {
		t.Fatalf("expected Read char-budget truncation and next_offset, got:\n%s", readBudgetOut)
	}
	searchBudgetOut, err := searcher.Search(ctx, refBudget, "budget-hit-", 50)
	if err != nil {
		t.Fatalf("Search budget_cap failed: %v", err)
	}
	if !strings.Contains(searchBudgetOut, "...(line truncated)") || !strings.Contains(searchBudgetOut, "more matches may exist") {
		t.Fatalf("expected Search char-budget truncation and early stop notice, got:\n%s", searchBudgetOut)
	}

	// 7. 单次请求兜底超时与尊重上层更短 deadline。
	timeoutRepo, err := NewOffloadRepo(fake, "offload", WithOffloadTimeout(40*time.Millisecond))
	if err != nil {
		t.Fatalf("NewOffloadRepo timeout failed: %v", err)
	}
	fake.blockGetCh = make(chan struct{})
	defer close(fake.blockGetCh)
	start := time.Now()
	_, err = timeoutRepo.ForSession("app-1", "s1").Read(context.Background(), refBig, 1, 5)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on blocked GetObject, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("timeout took too long: %s", elapsed)
	}

	longTimeoutRepo, err := NewOffloadRepo(fake, "offload", WithOffloadTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("NewOffloadRepo long timeout failed: %v", err)
	}
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelShort()
	startShort := time.Now()
	_, err = longTimeoutRepo.ForSession("app-1", "s1").Read(shortCtx, refBig, 1, 5)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shorter caller deadline to win, got %v", err)
	}
	if elapsed := time.Since(startShort); elapsed > time.Second {
		t.Fatalf("shorter caller deadline was not respected: %s", elapsed)
	}
}

func TestOffloadRepoDeleteSessionPaginationIdempotencyAndSafety(t *testing.T) {
	ctx := context.Background()
	fake := newFakeObjectClient()
	repo, err := NewOffloadRepo(fake, "offload")
	if err != nil {
		t.Fatalf("NewOffloadRepo failed: %v", err)
	}
	// 用小分页与批删阈值验证多页循环与批量切片。
	repo.listPageSize = 3
	repo.deleteBatchSize = 2

	s1 := repo.ForSession("app-1", "s1")
	for i := 0; i < 7; i++ {
		if _, err := s1.Save(ctx, "s1", "tc_"+strconv.Itoa(i), "payload"); err != nil {
			t.Fatalf("seed s1 failed: %v", err)
		}
	}
	// 同前缀会话 s10 与跨应用 app-2/s1 绝不能被误删。
	s10 := repo.ForSession("app-1", "s10")
	if _, err := s10.Save(ctx, "s10", "tc_keep", "keep-s10"); err != nil {
		t.Fatalf("seed s10 failed: %v", err)
	}
	otherApp := repo.ForSession("app-2", "s1")
	if _, err := otherApp.Save(ctx, "s1", "tc_keep", "keep-app2"); err != nil {
		t.Fatalf("seed app-2 failed: %v", err)
	}

	if err := repo.DeleteSession(ctx, "app-1", "s1"); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	// 7 个对象按每页 3 个列举 -> 3 页；每批最多 2 个删除 -> 全部删除且批次长度不超过 2。
	if fake.listCalls < 3 {
		t.Fatalf("expected paginated list calls >= 3, got %d", fake.listCalls)
	}
	if len(fake.deleteBatches) == 0 {
		t.Fatal("expected delete batches to be called")
	}
	for i, batch := range fake.deleteBatches {
		if len(batch) == 0 || len(batch) > 2 {
			t.Fatalf("batch %d size %d out of range [1,2]", i, len(batch))
		}
	}
	if len(fake.objects) != 2 {
		t.Fatalf("expected 2 remaining objects (s10 and app-2), got %d: %v", len(fake.objects), fake.objects)
	}
	if _, ok := fake.objects["offload/app-1/s10/tc_keep"]; !ok {
		t.Fatal("s10 object was mistakenly deleted")
	}
	if _, ok := fake.objects["offload/app-2/s1/tc_keep"]; !ok {
		t.Fatal("app-2 object was mistakenly deleted")
	}

	// 空会话 / 重复清理必须幂等返回 nil 且不发空删除请求。
	prevDeletes := len(fake.deleteBatches)
	if err := repo.DeleteSession(ctx, "app-1", "s1"); err != nil {
		t.Fatalf("idempotent DeleteSession failed: %v", err)
	}
	if len(fake.deleteBatches) != prevDeletes {
		t.Fatalf("idempotent DeleteSession should not invoke DeleteKeys on empty session")
	}

	// 非法 app_id / session_id 拒绝。
	for _, pair := range [][2]string{{"", "s1"}, {"app-1", ""}, {"app-1", "../s2"}, {"app/1", "s1"}} {
		if err := repo.DeleteSession(ctx, pair[0], pair[1]); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("DeleteSession(%q, %q) = %v, want ErrInvalidInput", pair[0], pair[1], err)
		}
	}

	// 删除错误必须中止并返回错误，供调用方重试。
	if _, err := s1.Save(ctx, "s1", "tc_err", "x"); err != nil {
		t.Fatal(err)
	}
	fake.deleteErr = errors.New("simulated delete failure")
	if err := repo.DeleteSession(ctx, "app-1", "s1"); err == nil {
		t.Fatal("expected DeleteSession error when DeleteKeys fails")
	}
	fake.deleteErr = nil

	// 服务端游标停滞（IsTruncated=true 且 NextContinuationToken 未推进）必须报错防死循环。
	for i := 0; i < 4; i++ {
		if _, err := s1.Save(ctx, "s1", "stall_"+strconv.Itoa(i), "x"); err != nil {
			t.Fatal(err)
		}
	}
	fake.stallToken = true
	if err := repo.DeleteSession(ctx, "app-1", "s1"); err == nil {
		t.Fatal("expected pagination stall error")
	}
}
