package mcp

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
)

// endpointState 维护单个 MCP 后端实例的会话连接与节点级熔断器状态。
type endpointState struct {
	url string

	connMu sync.Mutex

	mu                  sync.RWMutex
	session             *sdkmcp.ClientSession
	ready               bool
	state               CircuitState
	consecutiveFailures int
	openedAt            time.Time
	halfOpenInFlight    bool
}

func newEndpointState(endpointURL string) *endpointState {
	return &endpointState{
		url:   endpointURL,
		state: CircuitClosed,
	}
}

func (e *endpointState) activeSession() *sdkmcp.ClientSession {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.session
}

func (e *endpointState) setSession(sess *sdkmcp.ClientSession) {
	e.mu.Lock()
	e.session = sess
	e.ready = sess != nil
	e.mu.Unlock()
}

func (e *endpointState) closeSession() error {
	e.mu.Lock()
	sess := e.session
	e.session = nil
	e.ready = false
	e.mu.Unlock()
	if sess != nil {
		return sess.Close()
	}
	return nil
}

func (e *endpointState) closeIfSame(expected *sdkmcp.ClientSession) error {
	if expected == nil {
		return nil
	}
	e.mu.Lock()
	if e.session != expected {
		e.mu.Unlock()
		return nil
	}
	e.session = nil
	e.ready = false
	e.mu.Unlock()
	return expected.Close()
}

// tryAcquire 判定当前节点是否允许放行请求（返回 allowed, isHalfOpenProbe）。
// 熔断器关闭时始终放行；OPEN 且过冷却期时仅放行单次 HALF_OPEN 探活。
func (e *endpointState) tryAcquire(now time.Time, policy *CircuitBreakerPolicy) (bool, bool) {
	if policy == nil || policy.Disabled {
		return true, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	switch e.state {
	case CircuitClosed:
		return true, false
	case CircuitOpen:
		if now.Sub(e.openedAt) >= policy.Cooldown && !e.halfOpenInFlight {
			e.state = CircuitHalfOpen
			e.halfOpenInFlight = true
			return true, true
		}
		return false, false
	case CircuitHalfOpen:
		if !e.halfOpenInFlight {
			e.halfOpenInFlight = true
			return true, true
		}
		return false, false
	default:
		return true, false
	}
}

// recordSuccess 在传输层成功（含业务级 JSON-RPC error）时复位连续失败计数并关闭熔断器。
func (e *endpointState) recordSuccess() {
	e.mu.Lock()
	e.consecutiveFailures = 0
	e.state = CircuitClosed
	e.openedAt = time.Time{}
	e.halfOpenInFlight = false
	e.mu.Unlock()
}

// recordFailure 在发生基础设施/传输故障时累加失败计数，达阈值或半开失败时切入 OPEN 熔断态。
func (e *endpointState) recordFailure(now time.Time, policy *CircuitBreakerPolicy) {
	if policy == nil || policy.Disabled {
		return
	}
	e.mu.Lock()
	e.consecutiveFailures++
	if e.state == CircuitHalfOpen || e.consecutiveFailures >= policy.FailureThreshold {
		e.state = CircuitOpen
		e.openedAt = now
		e.ready = false
	}
	e.halfOpenInFlight = false
	e.mu.Unlock()
}

// releaseHalfOpen 在调用被上游主动取消（context.Canceled）时归还半开探活槽位，不计入失败。
func (e *endpointState) releaseHalfOpen() {
	e.mu.Lock()
	if e.state == CircuitHalfOpen {
		e.state = CircuitOpen
		e.halfOpenInFlight = false
	}
	e.mu.Unlock()
}

func (e *endpointState) snapshot(now time.Time, policy *CircuitBreakerPolicy) (ready bool, state CircuitState, failures int) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	state = e.state
	if policy != nil && !policy.Disabled && state == CircuitOpen && now.Sub(e.openedAt) >= policy.Cooldown {
		state = CircuitHalfOpen
	}
	ready = e.ready && state != CircuitOpen
	return ready, state, e.consecutiveFailures
}

// isInfraFailure 区分基础设施故障与业务/协议错误：
//   - 上游主动取消（context.Canceled）不归咎于下游；
//   - 服务端返回的 JSON-RPC Error（含经 wrapBusinessErrorResponse 包装的 HTTP 4xx 业务错误）说明节点存活，不触发熔断；
//   - 其余超时、连接拒绝、断流、5xx 均视为基础设施故障。
func isInfraFailure(parentCtx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if parentCtx != nil && errors.Is(parentCtx.Err(), context.Canceled) {
		return false
	}
	var rpcErr *jsonrpc.Error
	if errors.As(err, &rpcErr) {
		// go-sdk 会把底层 HTTP 5xx / 传输拒绝包装为 "rejected by transport" 的 jsonrpc.Error，此类属于基础设施故障。
		return strings.Contains(rpcErr.Message, "rejected by transport")
	}
	return true
}
