package service

import (
	"fmt"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
)

type tokenBucket struct {
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func (b *tokenBucket) allow(now time.Time, qps int) bool {
	if qps <= 0 {
		return true
	}
	want := float64(qps)
	if b.last.IsZero() {
		b.rate = want
		b.burst = want
		b.tokens = want
		b.last = now
	} else {
		if b.rate != want {
			b.rate = want
			b.burst = want
			if b.tokens > b.burst {
				b.tokens = b.burst
			}
		}
		if now.After(b.last) {
			elapsed := now.Sub(b.last).Seconds()
			b.tokens += elapsed * b.rate
			if b.tokens > b.burst {
				b.tokens = b.burst
			}
			b.last = now
		}
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

// runLimiter 原子管理四级并发与速率限流：业务 QPS、业务总并发、单用户非沙箱并发与单用户沙箱串行并发（固定 1）。
type runLimiter struct {
	mu             sync.Mutex
	buckets        map[string]*tokenBucket
	appTotal       map[string]int
	userNonSandbox map[string]int
	userSandbox    map[string]int
}

func newRunLimiter() *runLimiter {
	return &runLimiter{
		buckets:        make(map[string]*tokenBucket),
		appTotal:       make(map[string]int),
		userNonSandbox: make(map[string]int),
		userSandbox:    make(map[string]int),
	}
}

func userLimitKey(appID, userID string) string {
	return fmt.Sprintf("%d:%s:%s", len(appID), appID, userID)
}

func (l *runLimiter) acquire(now time.Time, appID, userID string, sandbox bool, policy storage.AppPolicy, defaultUserConc, sandboxConc int) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	// 1. 业务级入口速率上限（max_qps <= 0 视为不限制）。
	if policy.MaxQPS > 0 {
		bucket := l.buckets[appID]
		if bucket == nil {
			bucket = &tokenBucket{}
			l.buckets[appID] = bucket
		}
		if !bucket.allow(now, policy.MaxQPS) {
			return fmt.Errorf("%w: app %q exceeded max_qps=%d", ErrRateLimited, appID, policy.MaxQPS)
		}
	}

	// 2. 业务级总在途并发上限（max_concurrent_runs <= 0 视为不限制）。
	if policy.MaxConcurrentRuns > 0 && l.appTotal[appID] >= policy.MaxConcurrentRuns {
		return fmt.Errorf("%w: app %q reached max_concurrent_runs=%d", ErrConcurrencyLimited, appID, policy.MaxConcurrentRuns)
	}

	uk := userLimitKey(appID, userID)
	if sandbox {
		// 4. 单用户沙箱并发上限（Phase 1 固定为 1）。
		if sandboxConc <= 0 {
			sandboxConc = 1
		}
		if l.userSandbox[uk] >= sandboxConc {
			return fmt.Errorf("%w: user %q already has an active sandbox run", ErrSandboxConcurrency, userID)
		}
		l.userSandbox[uk]++
	} else {
		// 3. 单用户非沙箱并发上限（默认 3）。
		userCap := policy.MaxUserConcurrentRuns
		if userCap <= 0 {
			userCap = defaultUserConc
		}
		if userCap > 0 && l.userNonSandbox[uk] >= userCap {
			return fmt.Errorf("%w: user %q reached max_user_concurrent_runs=%d", ErrConcurrencyLimited, userID, userCap)
		}
		l.userNonSandbox[uk]++
	}
	l.appTotal[appID]++
	return nil
}

func (l *runLimiter) release(appID, userID string, sandbox bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.appTotal[appID] <= 1 {
		delete(l.appTotal, appID)
	} else {
		l.appTotal[appID]--
	}

	uk := userLimitKey(appID, userID)
	if sandbox {
		if l.userSandbox[uk] <= 1 {
			delete(l.userSandbox, uk)
		} else {
			l.userSandbox[uk]--
		}
	} else {
		if l.userNonSandbox[uk] <= 1 {
			delete(l.userNonSandbox, uk)
		} else {
			l.userNonSandbox[uk]--
		}
	}
}
