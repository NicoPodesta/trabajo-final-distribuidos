package q2imagefetcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"trabajo-final-distribuidos/common/control"
)

func (f *Fetcher) Run(ctx context.Context) (err error) {
	defer func() {
		err = errors.Join(err, f.downloadsQueue.Close(), f.publisher.Close(), f.outputStore.Close(), f.tombstones.Close())
	}()
	if f.enterprise != nil {
		defer f.enterprise.LogStats()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if err := ctx.Err(); err != nil {
		return err
	}

	consumingDone := make(chan struct{})
	stopperDone := make(chan struct{})
	jobs := make(chan downloadJob, 1)
	events := make(chan pipelineEvent, f.maxPendingRequests)
	registry := newRequestRegistry()
	work := newClientWorkTracker(ctx)
	controlListener, err := control.Start(f.settings, fmt.Sprintf("q2_image_fetcher_%d", f.id), func(clientID string) error {
		return f.forgetClient(ctx, clientID, events, work)
	}, f.markError)
	if err != nil {
		return err
	}
	receiverDone := make(chan error, 1)
	downloaderDone := make(chan error, f.downloadWorkers)
	publisherDone := make(chan error, 1)
	go func() {
		defer close(stopperDone)
		f.stopOnCancellation(ctx, consumingDone)
	}()

	slog.Info("Consuming Q2 image downloads", "queue", f.queueName, "fetcherID", f.id, "chunkSize", f.chunkSize,
		"maxPendingRequests", f.maxPendingRequests, "downloaders", f.downloadWorkers)
	go func() {
		receiverErr := f.receiveRequests(ctx, cancel, jobs, events, registry, work)
		close(jobs)
		close(consumingDone)
		receiverDone <- receiverErr
	}()
	for i := 0; i < f.downloadWorkers; i++ {
		go func() { downloaderDone <- f.downloadImages(ctx, cancel, jobs, events, work) }()
	}
	go func() { publisherDone <- f.publishImages(ctx, cancel, events, registry, work) }()

	// El publicador drena los eventos hasta que terminan todos los descargadores
	receiverErr := <-receiverDone
	controlErr := controlListener.Close()
	var downloaderErr error
	for i := 0; i < f.downloadWorkers; i++ {
		downloaderErr = errors.Join(downloaderErr, <-downloaderDone)
	}
	close(events)
	publisherErr := <-publisherDone
	<-stopperDone

	err = errors.Join(receiverErr, controlErr, downloaderErr, publisherErr)
	if cause := context.Cause(ctx); cause != nil && !errors.Is(err, cause) {
		err = errors.Join(err, cause)
	}
	return err
}

func (f *Fetcher) forgetClient(ctx context.Context, clientID string, events chan<- pipelineEvent, work *clientWorkTracker) error {
	if err := f.tombstones.Add(clientID); err != nil {
		return fmt.Errorf("persisting Q2 tombstone for client %q: %w", clientID, err)
	}
	if err := work.stopAndWait(ctx, clientID); err != nil {
		return err
	}
	done := make(chan error, 1)
	select {
	case events <- pipelineEvent{kind: clientFinished, job: downloadJob{clientID: clientID}, done: done}:
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (f *Fetcher) stopOnCancellation(ctx context.Context, consumingDone <-chan struct{}) {
	select {
	case <-consumingDone:
		return
	case <-ctx.Done():
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := f.downloadsQueue.StopConsuming(); err != nil {
			slog.Error("While stopping image downloads", "err", err)
		}
		select {
		case <-consumingDone:
			return
		case <-ticker.C:
		}
	}
}
