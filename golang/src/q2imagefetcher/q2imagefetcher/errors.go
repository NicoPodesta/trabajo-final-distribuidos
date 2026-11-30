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

func isImageSourceError(err error) bool {
	return errors.Is(err, errImageSource) && !errors.Is(err, errImageLocal)
}

func isClientFinishedCancellation(ctx context.Context, err error) bool {
	return errors.Is(context.Cause(ctx), errClientFinished) &&
		errors.Is(err, context.Canceled) &&
		!errors.Is(err, errImageLocal)
}
