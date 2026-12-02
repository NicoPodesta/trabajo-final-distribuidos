package q2imagefetcher

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

const downloadStartInterval = time.Second

func (f *Fetcher) downloadImages(ctx context.Context, cancel context.CancelCauseFunc, jobs <-chan downloadJob, events chan<- pipelineEvent, work *clientWorkTracker) error {
	waitForStart := func(ctx context.Context) error {
		nextStart := time.Now().Truncate(downloadStartInterval).Add(downloadStartInterval)
		for int(nextStart.Unix()%int64(f.fetcherAmount)) != f.id {
			nextStart = nextStart.Add(downloadStartInterval)
		}
		requestTimer := time.NewTimer(time.Until(nextStart))
		defer requestTimer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-requestTimer.C:
			return nil
		}
	}

	var workerErr error
	for job := range jobs {
		if ctx.Err() != nil {
			continue
		}
		jobCtx, end, started := work.begin(job.clientID)
		if !started {
			continue
		}
		var image *DownloadedImage
		imageRef := job.request.ImageRef
		var err error
		if f.enterprise != nil {
			imageRef, err = f.enterprise.ResolveImageURL(jobCtx, job.request)
		}
		if err == nil {
			err = waitForStart(jobCtx)
		}
		if err == nil {
			slog.Debug("Starting Q2 image download", "clientID", job.clientID, "imageID", job.imageID)
			image, err = DownloadImage(jobCtx, f.imagesDir, job.clientID, job.imageID, imageRef, waitForStart)
		}
		clientFinished := isClientFinishedCancellation(jobCtx, err)
		if err != nil && !clientFinished && (ctx.Err() != nil || !isImageSourceError(err)) {
			workerErr = errors.Join(workerErr, err)
			cancel(err)
		}
		slog.Debug("Finished Q2 image download", "clientID", job.clientID, "imageID", job.imageID, "err", err)
		// Run mantiene al publicador drenando hasta que este productor termina
		events <- pipelineEvent{kind: downloadFinished, job: job, image: image, err: err}
		end()
	}
	return workerErr
}
