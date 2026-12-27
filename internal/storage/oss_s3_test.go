package storage

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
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
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

type fakeS3Server struct {
	mu      sync.Mutex
	bucket  string
	objects map[string][]byte

	lastAuthHeader        string
	lastPutChecksumHeader string
	lastPutContentLength  int64
	lastDeleteContentMD5  string
	lastDeleteCRC32Header string
	lastRequestHost       string
	lastRequestPath       string
	failDeleteKey         string
	ignoreNoSuchKeyOnDel  string
}

func newFakeS3Server(bucket string) *fakeS3Server {
	return &fakeS3Server{
		bucket:  bucket,
		objects: make(map[string][]byte),
	}
}

func (s *fakeS3Server) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.lastAuthHeader = r.Header.Get("Authorization")
		s.lastRequestHost = r.Host
		s.lastRequestPath = r.URL.Path
		s.mu.Unlock()

		key, ok := s.extractKey(r)
		if !ok {
			http.Error(w, "invalid bucket", http.StatusNotFound)
			return
		}

		switch {
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			s.handleListV2(w, r)
		case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
			s.handleDeleteObjects(w, r)
		case r.Method == http.MethodPut:
			s.handlePutObject(w, r, key)
		case r.Method == http.MethodGet:
			s.handleGetObject(w, r, key)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

func (s *fakeS3Server) extractKey(r *http.Request) (string, bool) {
	// 兼容 Path-Style (/bucket/key) 与 Virtual-Host (bucket.host/key)。
	path := strings.TrimPrefix(r.URL.Path, "/")
	if strings.HasPrefix(r.Host, s.bucket+".") {
		return path, true
	}
	if path == s.bucket {
		return "", true
	}
	if strings.HasPrefix(path, s.bucket+"/") {
		return strings.TrimPrefix(path, s.bucket+"/"), true
	}
	return "", false
}

func (s *fakeS3Server) handlePutObject(w http.ResponseWriter, r *http.Request, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.mu.Lock()
	s.lastPutChecksumHeader = r.Header.Get("X-Amz-Checksum-Crc32")
	s.lastPutContentLength = r.ContentLength
	s.objects[key] = body
	s.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (s *fakeS3Server) handleGetObject(w http.ResponseWriter, _ *http.Request, key string) {
	s.mu.Lock()
	data, ok := s.objects[key]
	s.mu.Unlock()
	if !ok {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *fakeS3Server) handleListV2(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	token := r.URL.Query().Get("continuation-token")
	maxKeys := 1000
	if raw := r.URL.Query().Get("max-keys"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			maxKeys = n
		}
	}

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

	start := 0
	if token != "" {
		start = sort.Search(len(keys), func(i int) bool { return keys[i] > token })
	}
	var page []string
	truncated := false
	nextToken := ""
	if start < len(keys) {
		end := min(start+maxKeys, len(keys))
		page = keys[start:end]
		if end < len(keys) {
			truncated = true
			nextToken = page[len(page)-1]
		}
	}

	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	fmt.Fprintf(&buf, `<Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>%d</MaxKeys><IsTruncated>%t</IsTruncated>`,
		s.bucket, prefix, len(page), maxKeys, truncated)
	if nextToken != "" {
		fmt.Fprintf(&buf, `<NextContinuationToken>%s</NextContinuationToken>`, nextToken)
	}
	for _, k := range page {
		fmt.Fprintf(&buf, `<Contents><Key>%s</Key><Size>%d</Size></Contents>`, k, sizes[k])
	}
	buf.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

func (s *fakeS3Server) handleDeleteObjects(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	gotMD5 := r.Header.Get("Content-MD5")
	sum := md5.Sum(raw)
	wantMD5 := base64.StdEncoding.EncodeToString(sum[:])

	s.mu.Lock()
	s.lastDeleteContentMD5 = gotMD5
	s.lastDeleteCRC32Header = r.Header.Get("X-Amz-Checksum-Crc32")
	failKey := s.failDeleteKey
	noSuchKey := s.ignoreNoSuchKeyOnDel
	s.mu.Unlock()

	if gotMD5 == "" || gotMD5 != wantMD5 {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `<Error><Code>InvalidRequest</Code><Message>Missing or mismatched Content-MD5</Message></Error>`)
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

	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	s.mu.Lock()
	for _, obj := range req.Objects {
		switch obj.Key {
		case failKey:
			fmt.Fprintf(&buf, `<Error><Key>%s</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`, obj.Key)
		case noSuchKey:
			fmt.Fprintf(&buf, `<Error><Key>%s</Key><Code>NoSuchKey</Code><Message>Not Found</Message></Error>`, obj.Key)
		default:
			delete(s.objects, obj.Key)
			fmt.Fprintf(&buf, `<Deleted><Key>%s</Key></Deleted>`, obj.Key)
		}
	}
	s.mu.Unlock()
	buf.WriteString(`</DeleteResult>`)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

type fakeS3Snapshot struct {
	authHeader        string
	putChecksumHeader string
	putContentLength  int64
	deleteContentMD5  string
	deleteCRC32Header string
	requestPath       string
}

func (s *fakeS3Server) snapshot() fakeS3Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return fakeS3Snapshot{
		authHeader:        s.lastAuthHeader,
		putChecksumHeader: s.lastPutChecksumHeader,
		putContentLength:  s.lastPutContentLength,
		deleteContentMD5:  s.lastDeleteContentMD5,
		deleteCRC32Header: s.lastDeleteCRC32Header,
		requestPath:       s.lastRequestPath,
	}
}

func TestS3ObjectClientValidation(t *testing.T) {
	valid := config.OSSConfig{
		Endpoint:        "https://s3.cn-east-1.qiniucs.com",
		Bucket:          "magent",
		Region:          "cn-east-1",
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
		Timeout:         10 * time.Second,
	}
	cases := map[string]func(*config.OSSConfig){
		"empty endpoint": func(c *config.OSSConfig) { c.Endpoint = "" },
		"bad endpoint":   func(c *config.OSSConfig) { c.Endpoint = "ftp://bad" },
		"empty bucket":   func(c *config.OSSConfig) { c.Bucket = "" },
		"empty ak":       func(c *config.OSSConfig) { c.AccessKeyID = "" },
		"empty sk":       func(c *config.OSSConfig) { c.AccessKeySecret = "" },
		"neg timeout":    func(c *config.OSSConfig) { c.Timeout = -1 * time.Second },
		"space region":   func(c *config.OSSConfig) { c.Region = "cn east 1" },
		"ctrl region":    func(c *config.OSSConfig) { c.Region = "cn-east-1\n" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := valid
			mutate(&cfg)
			if _, err := NewS3ObjectClient(cfg, nil); err == nil {
				t.Fatalf("expected NewS3ObjectClient to fail for %s", name)
			}
		})
	}
}

func TestS3ObjectClientPathStyleQiniuCompatibleProtocol(t *testing.T) {
	ctx := context.Background()
	fake := newFakeS3Server("magent-offload")
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	cfg := config.OSSConfig{
		Endpoint:        srv.URL,
		Bucket:          "magent-offload",
		Region:          "cn-east-1",
		AccessKeyID:     "qiniu-ak",
		AccessKeySecret: "qiniu-sk",
		Prefix:          "offload",
		Timeout:         10 * time.Second,
	}
	client, err := NewS3ObjectClient(cfg, srv.Client())
	if err != nil {
		t.Fatalf("NewS3ObjectClient failed: %v", err)
	}

	// PutObject：验证 Path-Style 路径、SigV4 Region、Content-Length 且不发 CRC32 校验头。
	body := "hello qiniu s3\nline2\n"
	if err := client.PutObject(ctx, "offload/app-1/s1/tc1", strings.NewReader(body), int64(len(body))); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}
	snap := fake.snapshot()
	if !strings.Contains(snap.authHeader, "/cn-east-1/s3/aws4_request") {
		t.Fatalf("expected SigV4 region cn-east-1 in Authorization, got %q", snap.authHeader)
	}
	if snap.requestPath != "/magent-offload/offload/app-1/s1/tc1" {
		t.Fatalf("expected path-style request path, got %q", snap.requestPath)
	}
	if snap.putContentLength != int64(len(body)) {
		t.Fatalf("expected explicit Content-Length=%d, got %d", len(body), snap.putContentLength)
	}
	if snap.putChecksumHeader != "" {
		t.Fatalf("unexpected CRC32 header on PutObject: %q", snap.putChecksumHeader)
	}

	// GetObject：正常读取 + 404/NoSuchKey 归一化为 storage.ErrNotFound。
	rc, err := client.GetObject(ctx, "offload/app-1/s1/tc1")
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(got) != body {
		t.Fatalf("GetObject body = (%q, %v), want %q", string(got), err, body)
	}
	if _, err := client.GetObject(ctx, "offload/app-1/s1/missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetObject missing = %v, want ErrNotFound", err)
	}

	// ListKeysPage：验证 ListObjectsV2 分页。
	for i := 2; i <= 4; i++ {
		k := fmt.Sprintf("offload/app-1/s1/tc%d", i)
		if err := client.PutObject(ctx, k, strings.NewReader("v"), 1); err != nil {
			t.Fatalf("seed %s failed: %v", k, err)
		}
	}
	p1, err := client.ListKeysPage(ctx, "offload/app-1/s1/", "", 2)
	if err != nil {
		t.Fatalf("ListKeysPage p1 failed: %v", err)
	}
	if len(p1.Keys) != 2 || !p1.IsTruncated || p1.NextContinuationToken == "" {
		t.Fatalf("unexpected p1: %+v", p1)
	}
	p2, err := client.ListKeysPage(ctx, "offload/app-1/s1/", p1.NextContinuationToken, 2)
	if err != nil {
		t.Fatalf("ListKeysPage p2 failed: %v", err)
	}
	if len(p2.Keys) != 2 || p2.IsTruncated {
		t.Fatalf("unexpected p2: %+v", p2)
	}

	// DeleteKeys：验证携带标准 Content-MD5、不发 CRC32、忽略 NoSuchKey 且暴露真实部分失败。
	fake.mu.Lock()
	fake.ignoreNoSuchKeyOnDel = "offload/app-1/s1/already-gone"
	fake.mu.Unlock()
	if err := client.DeleteKeys(ctx, []string{"offload/app-1/s1/tc1", "offload/app-1/s1/already-gone"}); err != nil {
		t.Fatalf("DeleteKeys with NoSuchKey should succeed, got %v", err)
	}
	delSnap := fake.snapshot()
	if delSnap.deleteContentMD5 == "" {
		t.Fatal("expected Content-MD5 header on DeleteObjects")
	}
	if delSnap.deleteCRC32Header != "" {
		t.Fatalf("unexpected x-amz-checksum-crc32 header on DeleteObjects: %q", delSnap.deleteCRC32Header)
	}

	fake.mu.Lock()
	fake.failDeleteKey = "offload/app-1/s1/tc2"
	fake.mu.Unlock()
	if err := client.DeleteKeys(ctx, []string{"offload/app-1/s1/tc2", "offload/app-1/s1/tc3"}); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("expected AccessDenied partial delete error, got %v", err)
	}
}

type hostRewriteRoundTripper struct {
	targetURL string
	inner     http.RoundTripper
	seenHost  string
	seenPath  string
}

func (rt *hostRewriteRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.seenHost = req.URL.Host
	rt.seenPath = req.URL.Path
	cloned := req.Clone(req.Context())
	cloned.Host = req.URL.Host
	cloned.URL.Scheme = "http"
	cloned.URL.Host = strings.TrimPrefix(rt.targetURL, "http://")
	return rt.inner.RoundTrip(cloned)
}

func TestS3ObjectClientVirtualHostStyleAndEndToEndRepo(t *testing.T) {
	ctx := context.Background()
	fake := newFakeS3Server("my-bucket")
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	// 1. 验证 forcePathStyle=false（Virtual-Host 风格，如阿里云 OSS 公网）。
	vhostRT := &hostRewriteRoundTripper{targetURL: srv.URL, inner: srv.Client().Transport}
	forceFalse := false
	vhostCfg := config.OSSConfig{
		Endpoint:        "http://oss-cn-hangzhou.example.internal",
		Bucket:          "my-bucket",
		Region:          "oss-cn-hangzhou",
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
		ForcePathStyle:  &forceFalse,
		Timeout:         10 * time.Second,
	}
	vhostClient, err := NewS3ObjectClient(vhostCfg, &http.Client{Transport: vhostRT})
	if err != nil {
		t.Fatalf("NewS3ObjectClient vhost failed: %v", err)
	}
	if err := vhostClient.PutObject(ctx, "offload/a/s/t1", strings.NewReader("ok"), 2); err != nil {
		t.Fatalf("vhost PutObject failed: %v", err)
	}
	if vhostRT.seenHost != "my-bucket.oss-cn-hangzhou.example.internal" || vhostRT.seenPath != "/offload/a/s/t1" {
		t.Fatalf("expected virtual-host routing, got host=%q path=%q", vhostRT.seenHost, vhostRT.seenPath)
	}

	// 2. 验证 NewOSSOffloadRepo 端到端闭环（Save -> Read -> Search -> ReadRaw -> DeleteSession）。
	repoCfg := config.OSSConfig{
		Endpoint:        srv.URL,
		Bucket:          "my-bucket",
		Region:          "cn-east-1",
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
		Prefix:          "offload",
		Timeout:         10 * time.Second,
	}
	repo, err := NewOSSOffloadRepo(repoCfg, srv.Client())
	if err != nil {
		t.Fatalf("NewOSSOffloadRepo failed: %v", err)
	}
	scoped := repo.ForSession("app-e2e", "sess-e2e")
	ref, err := scoped.Save(ctx, "sess-e2e", "call_1", "row1\nrow2 target\nrow3\n")
	if err != nil {
		t.Fatalf("e2e Save failed: %v", err)
	}
	if ref != "app-e2e/sess-e2e/call_1" {
		t.Fatalf("unexpected e2e ref: %q", ref)
	}
	readOut, err := scoped.Read(ctx, ref, 1, 10)
	if err != nil || !strings.Contains(readOut, "row2 target") {
		t.Fatalf("e2e Read = (%q, %v)", readOut, err)
	}
	searchOut, err := scoped.(session.OffloadSearcher).Search(ctx, ref, "target", 5)
	if err != nil || !strings.Contains(searchOut, "L2: row2 target") {
		t.Fatalf("e2e Search = (%q, %v)", searchOut, err)
	}
	rawOut, err := scoped.(session.OffloadRawReader).ReadRaw(ctx, ref)
	if err != nil || string(rawOut) != "row1\nrow2 target\nrow3\n" {
		t.Fatalf("e2e ReadRaw = (%q, %v)", string(rawOut), err)
	}
	if err := repo.DeleteSession(ctx, "app-e2e", "sess-e2e"); err != nil {
		t.Fatalf("e2e DeleteSession failed: %v", err)
	}
	if _, err := scoped.(session.OffloadRawReader).ReadRaw(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after DeleteSession, got %v", err)
	}
}
