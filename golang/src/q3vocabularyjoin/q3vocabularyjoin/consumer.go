package q3vocabularyjoin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"trabajo-final-distribuidos/common/control"
	"trabajo-final-distribuidos/common/middleware"
)

func (join *VocabularyJoin) Run(ctx context.Context) (err error) {
	defer func() {
		err = errors.Join(err, join.vocabularyQueue.Close(), join.resultsPublisher.Close(), join.outputStore.Close(), join.tombstones.Close())
	}()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := join.recover(); err != nil {
		return err
	}
	markError := func(err error) {
		join.markError(err)
		cancel(err)
	}
	controlListener, err := control.Start(join.settings, fmt.Sprintf("q3_vocabulary_join_%d", join.joinID), join.forget, markError)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, controlListener.Close())
	}()

	consumingDone := make(chan struct{})
	stopperDone := make(chan struct{})
	go func() {
		defer close(stopperDone)
		join.stopOnCancellation(ctx, consumingDone)
	}()

	slog.Info("Consuming Q3 vocabulary", "queue", join.queueName)
	var processingErr error
	err = join.vocabularyQueue.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
		if processingErr != nil || ctx.Err() != nil {
			nack()
			return
		}
		if processingErr = join.handleMessage(msg); processingErr != nil {
			markError(processingErr)
			nack()
			return
		}
		ack()
	})
	close(consumingDone)
	<-stopperDone

	if processingErr != nil {
		return processingErr
	}
	cause := context.Cause(ctx)
	if cause != nil && !errors.Is(cause, context.Canceled) {
		return errors.Join(cause, err)
	}
	if err != nil {
		return err
	}
	return cause
}

func (join *VocabularyJoin) stopOnCancellation(ctx context.Context, consumingDone <-chan struct{}) {
	select {
	case <-consumingDone:
		return
	case <-ctx.Done():
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := join.vocabularyQueue.StopConsuming(); err != nil {
			slog.Error("While stopping Q3 vocabulary consumption", "err", err)
		}
		select {
		case <-consumingDone:
			return
		case <-ticker.C:
		}
	}
}
