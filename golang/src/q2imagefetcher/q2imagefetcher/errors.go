package q2imagefetcher

import (
	"context"
	"errors"
)

var (
	errImageSource    = errors.New("image source failure")
	errImageLocal     = errors.New("local image I/O failure")
	errClientFinished = errors.New("Q2 client finished")
)

const (
	imageErrorInvalidURL            = "invalid_url"
	imageErrorUnsupportedScheme     = "unsupported_scheme"
	imageErrorMissingHost           = "missing_host"
	imageErrorRequest               = "request_error"
	imageErrorBodyRead              = "body_read_error"
	imageErrorEmptyBody             = "empty_body"
	imageErrorContentLengthMismatch = "content_length_mismatch"
	imageErrorTimeout               = "timeout"
	imageErrorRetryBudgetExhausted  = "retry_budget_exhausted"
	imageErrorUnknownSource         = "unknown_source_error"
)

type classifiedImageError struct {
	kind  string
	cause error
}

func (e *classifiedImageError) Error() string {
	return e.cause.Error()
}

func (e *classifiedImageError) Unwrap() error {
	return e.cause
}

func withImageErrorKind(kind string, cause error) error {
	return &classifiedImageError{kind: kind, cause: cause}
}

func imageErrorKind(err error) string {
	var classified *classifiedImageError
	if errors.As(err, &classified) && classified.kind != "" {
		return classified.kind
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return imageErrorRetryBudgetExhausted
	}
	return imageErrorUnknownSource
}

func isImageSourceError(err error) bool {
	return errors.Is(err, errImageSource) && !errors.Is(err, errImageLocal)
}

func isClientFinishedCancellation(ctx context.Context, err error) bool {
	return errors.Is(context.Cause(ctx), errClientFinished) &&
		errors.Is(err, context.Canceled) &&
		!errors.Is(err, errImageLocal)
}
