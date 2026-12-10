package streamutil

import (
	"context"
	"errors"
	"net"
	"net/http"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

type statusCoder interface {
	StatusCode() int
}

// WrapError 基于上下文取消、网络错误与结构化 HTTP 状态码将底层错误归一为 *ai.ModelsError。
func WrapError(ctx context.Context, err error, statusCode int) *ai.ModelsError {
	if err == nil {
		return nil
	}
	var me *ai.ModelsError
	if errors.As(err, &me) {
		return me
	}
	if ctx != nil && ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return &ai.ModelsError{
			Code:      ai.ModelsErrorStream,
			Message:   err.Error(),
			Cause:     err,
			Retryable: false,
		}
	}

	if statusCode == 0 {
		var sc statusCoder
		if errors.As(err, &sc) {
			statusCode = sc.StatusCode()
		}
	}

	switch {
	case statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		return &ai.ModelsError{Code: ai.ModelsErrorAuth, Message: err.Error(), Cause: err, Retryable: false}
	case isRetryableStatus(statusCode):
		return &ai.ModelsError{Code: ai.ModelsErrorProvider, Message: err.Error(), Cause: err, Retryable: true}
	case statusCode >= 400 && statusCode < 500:
		return &ai.ModelsError{Code: ai.ModelsErrorValidation, Message: err.Error(), Cause: err, Retryable: false}
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return &ai.ModelsError{Code: ai.ModelsErrorStream, Message: err.Error(), Cause: err, Retryable: netErr.Timeout()}
	}

	return &ai.ModelsError{Code: ai.ModelsErrorProvider, Message: err.Error(), Cause: err, Retryable: false}
}
