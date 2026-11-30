package q2imagefetcher

import (
	"context"
	"errors"
	"log/slog"
)

func (f *Fetcher) downloadImages(ctx context.Context, cancel context.CancelCauseFunc, jobs <-chan downloadJob, events chan<- pipelineEvent, work *clientWorkTracker) error {
	var workerErr error
	for job := range jobs {
		if ctx.Err() != nil {
			continue
		}
		jobCtx, end, started := work.begin(job.clientID)
		if !started {
			continue
		}
		slog.Debug("Starting Q2 image download", "clientID", job.clientID, "imageID", job.imageID)
		image, err := DownloadImage(jobCtx, f.imagesDir, job.clientID, job.imageID, job.request.ImageRef)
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
