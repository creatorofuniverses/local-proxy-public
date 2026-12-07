package event

import (
	"context"
	"errors"
	"net"
	"os"
)

func ClassifyStatus(status int) ErrorClass {
	switch {
	case status == 429:
		return ErrRateLimit
	case status == 401 || status == 403:
		return ErrAuth
	case status >= 400 && status < 500:
		return ErrBadRequest
	case status >= 500:
		return ErrServerError
	}
	return ""
}

// ClassifyTransport отображает ошибку транспорта на пару outcome/error_class.
// context.Canceled означает уход клиента, а не отказ апстрима.
func ClassifyTransport(err error) (Outcome, ErrorClass) {
	switch {
	case err == nil:
		return OutcomeOK, ""
	case errors.Is(err, context.Canceled):
		return OutcomeClientAbort, ""
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return OutcomeTimeout, ErrTimeout
	}
	var nerr net.Error
	if errors.As(err, &nerr) && nerr.Timeout() {
		return OutcomeTimeout, ErrTimeout
	}
	var operr *net.OpError
	if errors.As(err, &operr) {
		return OutcomeUpstreamError, ErrConnection
	}
	return OutcomeUpstreamError, ErrConnection
}
