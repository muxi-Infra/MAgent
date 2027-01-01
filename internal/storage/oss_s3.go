package storage

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/muxi-Infra/MAgent/internal/config"
)

// S3ObjectClient 是基于 S3 兼容协议的 ObjectClient 生产适配器，
// 统一屏蔽七牛云 Kodo、MinIO、阿里云 OSS 与 AWS S3 之间的寻址风格、校验头与错误码差异。
type S3ObjectClient struct {
	client  *s3.Client
	bucket  string
	timeout time.Duration
}

var _ ObjectClient = (*S3ObjectClient)(nil)

// NewS3ObjectClient 按 OSSConfig 构造 S3 兼容对象存储防腐客户端。
// httpClient 为 nil 时自动创建独立标准客户端；严禁传入 SSRF protectedClient，因基础设施网段默认在黑名单内。
func NewS3ObjectClient(cfg config.OSSConfig, httpClient *http.Client) (*S3ObjectClient, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	bucket := strings.TrimSpace(cfg.Bucket)
	ak := strings.TrimSpace(cfg.AccessKeyID)
	sk := strings.TrimSpace(cfg.AccessKeySecret)
	if endpoint == "" || bucket == "" || ak == "" || sk == "" {
		return nil, fmt.Errorf("%w: oss endpoint, bucket, accessKeyId and accessKeySecret are required", ErrInvalidInput)
	}
	if !validOSSEndpoint(endpoint) {
		return nil, fmt.Errorf("%w: invalid oss endpoint", ErrInvalidInput)
	}
	if cfg.Region != "" && (strings.IndexFunc(cfg.Region, unicode.IsSpace) >= 0 || strings.IndexFunc(cfg.Region, unicode.IsControl) >= 0) {
		return nil, fmt.Errorf("%w: invalid oss region", ErrInvalidInput)
	}
	if cfg.Timeout < 0 {
		return nil, fmt.Errorf("%w: oss timeout must be non-negative", ErrInvalidInput)
	}
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = defaultOffloadRequestTimeout
	}
	if httpClient == nil {
		if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
			transport := base.Clone()
			transport.ResponseHeaderTimeout = timeout
			httpClient = &http.Client{Transport: transport}
		} else {
			httpClient = &http.Client{Transport: http.DefaultTransport}
		}
	}

	// 显式构造静态凭据与自定义 Endpoint，不加载宿主机 AWS 环境变量或云元数据，恪守凭据边界。
	client := s3.New(s3.Options{
		BaseEndpoint:               aws.String(endpoint),
		Region:                     cfg.EffectiveRegion(),
		Credentials:                credentials.NewStaticCredentialsProvider(ak, sk, ""),
		UsePathStyle:               cfg.UsePathStyle(),
		HTTPClient:                 httpClient,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	return &S3ObjectClient{
		client:  client,
		bucket:  bucket,
		timeout: timeout,
	}, nil
}

// NewOSSOffloadRepo 按 OSSConfig 一步装配生产 S3 客户端与 OffloadRepo，供服务端启动入口调用。
func NewOSSOffloadRepo(cfg config.OSSConfig, httpClient *http.Client) (*OffloadRepo, error) {
	client, err := NewS3ObjectClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	return NewOffloadRepo(client, cfg.Prefix, WithOffloadTimeout(client.timeout))
}

func (c *S3ObjectClient) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return withFallbackTimeout(ctx, c.timeout)
}

// Ping 通过 S3 HeadBucket 校验端点连通性、AK/SK 签名与目标桶权限。
func (c *S3ObjectClient) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	opCtx, cancel := c.withTimeout(ctx)
	defer cancel()

	_, err := c.client.HeadBucket(opCtx, &s3.HeadBucketInput{
		Bucket: aws.String(c.bucket),
	})
	return err
}

func (c *S3ObjectClient) PutObject(ctx context.Context, key string, body io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	opCtx, cancel := c.withTimeout(ctx)
	defer cancel()

	input := &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Body:   body,
	}
	if size >= 0 {
		input.ContentLength = aws.Int64(size)
	}
	_, err := c.client.PutObject(opCtx, input)
	return err
}

func (c *S3ObjectClient) GetObject(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	opCtx, cancel := c.withTimeout(ctx)
	out, err := c.client.GetObject(opCtx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		cancel()
		if isS3NotFound(err) {
			return nil, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return nil, err
	}
	return &cancelOnCloseReadCloser{
		ReadCloser: out.Body,
		cancel:     cancel,
	}, nil
}

func (c *S3ObjectClient) ListKeysPage(ctx context.Context, prefix, continuationToken string, maxKeys int) (ListKeysResult, error) {
	if err := ctx.Err(); err != nil {
		return ListKeysResult{}, err
	}
	if maxKeys <= 0 || maxKeys > defaultOffloadListPageSize {
		maxKeys = defaultOffloadListPageSize
	}

	opCtx, cancel := c.withTimeout(ctx)
	defer cancel()

	input := &s3.ListObjectsV2Input{
		Bucket:  aws.String(c.bucket),
		Prefix:  aws.String(prefix),
		MaxKeys: aws.Int32(int32(maxKeys)),
	}
	if continuationToken != "" {
		input.ContinuationToken = aws.String(continuationToken)
	}
	out, err := c.client.ListObjectsV2(opCtx, input)
	if err != nil {
		return ListKeysResult{}, err
	}

	keys := make([]string, 0, len(out.Contents))
	for _, obj := range out.Contents {
		if k := aws.ToString(obj.Key); k != "" {
			keys = append(keys, k)
		}
	}
	return ListKeysResult{
		Keys:                  keys,
		NextContinuationToken: aws.ToString(out.NextContinuationToken),
		IsTruncated:           aws.ToBool(out.IsTruncated),
	}, nil
}

func (c *S3ObjectClient) DeleteKeys(ctx context.Context, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}

	for start := 0; start < len(keys); start += maxOffloadDeleteBatchSize {
		end := min(start+maxOffloadDeleteBatchSize, len(keys))
		batch := keys[start:end]
		objs := make([]types.ObjectIdentifier, 0, len(batch))
		for _, k := range batch {
			objs = append(objs, types.ObjectIdentifier{Key: aws.String(k)})
		}

		opCtx, cancel := c.withTimeout(ctx)
		out, err := c.client.DeleteObjects(opCtx, &s3.DeleteObjectsInput{
			Bucket: aws.String(c.bucket),
			Delete: &types.Delete{
				Objects: objs,
				Quiet:   aws.Bool(true),
			},
		}, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, withDeleteObjectsContentMD5)
		})
		cancel()
		if err != nil {
			return err
		}

		var failed []string
		for _, delErr := range out.Errors {
			code := aws.ToString(delErr.Code)
			if code == "NoSuchKey" {
				continue
			}
			failed = append(failed, fmt.Sprintf("%s (%s: %s)",
				aws.ToString(delErr.Key), code, aws.ToString(delErr.Message)))
		}
		if len(failed) > 0 {
			return fmt.Errorf("storage: s3 batch delete failed for %d keys: %s", len(failed), strings.Join(failed, "; "))
		}
	}
	return nil
}

// withDeleteObjectsContentMD5 在 SigV4 签名前为 DeleteObjects 补算标准 Content-MD5 并移除第三方 S3 不兼容的 CRC32 头，
// 兼容七牛云 Kodo、MinIO 与阿里云 OSS 等要求传统 Content-MD5 校验的后端。
func withDeleteObjectsContentMD5(stack *middleware.Stack) error {
	return stack.Finalize.Insert(middleware.FinalizeMiddlewareFunc(
		"MAgentDeleteObjectsContentMD5",
		func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
			req, ok := in.Request.(*smithyhttp.Request)
			if !ok {
				return next.HandleFinalize(ctx, in)
			}
			stream := req.GetStream()
			if stream != nil {
				payload, err := io.ReadAll(stream)
				if err != nil {
					return middleware.FinalizeOutput{}, middleware.Metadata{}, err
				}
				updated, err := req.SetStream(bytes.NewReader(payload))
				if err != nil {
					return middleware.FinalizeOutput{}, middleware.Metadata{}, err
				}
				req = updated
				sum := md5.Sum(payload)
				req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
				req.Header.Del("X-Amz-Checksum-Crc32")
				req.Header.Del("X-Amz-Sdk-Checksum-Algorithm")
				in.Request = req
			}
			return next.HandleFinalize(ctx, in)
		},
	), "Signing", middleware.Before)
}

func isS3NotFound(err error) bool {
	var noSuchKey *types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		if code == "NoSuchKey" || code == "NotFound" || code == "404" {
			return true
		}
	}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	return false
}

func validOSSEndpoint(raw string) bool {
	if !utf8.ValidString(raw) || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return false
	}
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Hostname() != "" && u.User == nil
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnCloseReadCloser) Close() error {
	err := c.ReadCloser.Close()
	if c.cancel != nil {
		c.cancel()
	}
	return err
}
