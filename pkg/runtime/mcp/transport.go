package mcp

import (
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
)

type transportFactory func(name string, cfg ServerConfig) (sdkmcp.Transport, error)

func defaultTransportFactory(name string, cfg ServerConfig) (sdkmcp.Transport, error) {
	switch cfg.Transport {
	case TransportStdio:
		cmd := exec.Command(cfg.Command, cfg.Args...)
		if cfg.Cwd != "" {
			cmd.Dir = cfg.Cwd
		}
		if len(cfg.Env) > 0 {
			cmd.Env = mergeProcessEnv(os.Environ(), cfg.Env)
		}
		return &sdkmcp.CommandTransport{Command: cmd}, nil

	case TransportHTTP, TransportSSE:
		client, err := newAuthHTTPClient(cfg)
		if err != nil {
			return nil, fmt.Errorf("%w: server %q: %v", ErrServerConnect, name, err)
		}
		if cfg.Transport == TransportHTTP {
			return &sdkmcp.StreamableClientTransport{
				Endpoint:   cfg.URL,
				HTTPClient: client,
			}, nil
		}
		return &sdkmcp.SSEClientTransport{
			Endpoint:   cfg.URL,
			HTTPClient: client,
		}, nil

	default:
		return nil, fmt.Errorf("%w: unsupported transport %q", ErrInvalidConfig, cfg.Transport)
	}
}

func mergeProcessEnv(base []string, extra map[string]string) []string {
	merged := make(map[string]string, len(base)+len(extra))
	for _, kv := range base {
		if k, v, ok := strings.Cut(kv, "="); ok {
			merged[k] = v
		}
	}
	maps.Copy(merged, extra)

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}

func newAuthHTTPClient(cfg ServerConfig) (*http.Client, error) {
	token, err := cfg.resolveBearerToken()
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Transport: &authRoundTripper{
			base:     http.DefaultTransport,
			headers:  maps.Clone(cfg.Headers),
			token:    token,
			provider: cfg.HeaderProvider,
		},
	}, nil
}

type authRoundTripper struct {
	base     http.RoundTripper
	headers  map[string]string
	token    string
	provider HeaderProvider
}

func (rt *authRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	for k, v := range rt.headers {
		cloned.Header.Set(k, v)
	}
	if rt.token != "" {
		cloned.Header.Set("Authorization", "Bearer "+rt.token)
	}
	if rt.provider != nil {
		dynHeaders, err := rt.provider(req.Context())
		if err != nil {
			return nil, err
		}
		for k, vals := range dynHeaders {
			cloned.Header.Del(k)
			for _, v := range vals {
				cloned.Header.Add(k, v)
			}
		}
	}
	base := rt.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(cloned)
}
