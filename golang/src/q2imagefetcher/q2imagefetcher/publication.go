package q2imagefetcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/result"
)

// Solo la goroutine de publicación modifica este estado y usa el Publisher
type pendingImage struct {
	receipts []requestReceipt
}

type clientPending struct {
	images map[string]*pendingImage
}

func (f *Fetcher) publishImages(ctx context.Context, cancel context.CancelCauseFunc, events <-chan pipelineEvent, registry *requestRegistry) error {
	clients := make(map[string]*clientPending)
	var processingErr error
	for event := range events {
		if ctx.Err() != nil {
			// No empezar publicaciones al apagar. Las imágenes completas quedan en
			// cache para que la reentrega no repita el GET.
			if event.kind == requestReceived {
				event.receipt.nack()
			}
			continue
		}

		state := clients[event.job.clientID]
		if state == nil {
			state = &clientPending{images: make(map[string]*pendingImage)}
			clients[event.job.clientID] = state
		}
		var err error
		switch event.kind {
		case requestReceived:
			key := requestKey{clientID: event.job.clientID, requestID: event.job.imageID}
			if f.outputConfirmed(key) {
				completePath, partialPath := imageCachePaths(f.imagesDir, key.clientID, key.requestID)
				if err := errors.Join(removeImageFile(completePath), removeImageFile(partialPath)); err != nil {
					slog.Warn("Failed to remove confirmed Q2 image cache", "clientID", key.clientID,
						"imageID", key.requestID, "err", err)
				}
				event.receipt.ack()
				registry.complete(key)
				if len(state.images) == 0 {
					delete(clients, event.job.clientID)
				}
				continue
			}
			if pending := state.images[event.job.imageID]; pending != nil {
				pending.receipts = append(pending.receipts, event.receipt)
				continue
			}
			state.images[event.job.imageID] = &pendingImage{receipts: []requestReceipt{event.receipt}}
		case downloadFinished:
			err = f.resolveImage(ctx, event, state)
			if err == nil {
				registry.complete(requestKey{clientID: event.job.clientID, requestID: event.job.imageID})
				if len(state.images) == 0 {
					delete(clients, event.job.clientID)
				}
			}
		}
		if err != nil {
			processingErr = errors.Join(processingErr, err)
			cancel(err)
		}
	}

	// También quedan aca los pedidos registrados que nunca llegaron al
	// download worker.
	for clientID, state := range clients {
		if ctx.Err() == nil {
			err := fmt.Errorf("Q2 pipeline ended with pending work for client %q", clientID)
			processingErr = errors.Join(processingErr, err)
			cancel(err)
		}
		for _, pending := range state.images {
			for _, receipt := range pending.receipts {
				receipt.nack()
			}
		}
	}
	return processingErr
}

func (f *Fetcher) resolveImage(ctx context.Context, event pipelineEvent, state *clientPending) error {
	pending, exists := state.images[event.job.imageID]
	if !exists {
		err := fmt.Errorf("Q2 download result without pending request: client %q image %q", event.job.clientID, event.job.imageID)
		if event.image != nil {
			err = errors.Join(err, removeImageFile(event.image.Path))
		}
		return err
	}
	if event.err != nil {
		if !isImageSourceError(event.err) {
			return event.err
		}
		slog.Warn("Failed to download image from source, publishing result without image", "clientID", event.job.clientID,
			"imageID", event.job.imageID, "url", event.job.request.ImageRef, "err", event.err)
		msg, err := inner.SerializeQ2Results(event.job.clientID, []result.Q2Result{{
			RequestID: event.job.imageID,
			Name:      event.job.request.Name,
			Url:       event.job.request.Url,
		}})
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := f.publisher.Publish(event.job.clientID, *msg); err != nil {
			return err
		}
	} else {
		slog.Debug("Starting Q2 image publication", "clientID", event.job.clientID, "imageID", event.job.imageID)
		if err := f.publishDownloadedImage(ctx, event.job.clientID, event.job.imageID, event.job.request, event.image); err != nil {
			return err
		}
		slog.Debug("Published complete image", "clientID", event.job.clientID, "imageID", event.job.imageID)
	}
	key := requestKey{clientID: event.job.clientID, requestID: event.job.imageID}
	if err := f.confirmOutput(key); err != nil {
		return fmt.Errorf("persisting confirmed Q2 output: %w", err)
	}
	// El WAL durable permite confirmar la entrada aunque se pierda la conexión
	// antes de que RabbitMQ reciba este ACK.
	for _, receipt := range pending.receipts {
		receipt.ack()
	}
	if event.image != nil {
		if err := removeImageFile(event.image.Path); err != nil {
			slog.Warn("Failed to remove confirmed Q2 image", "clientID", event.job.clientID,
				"imageID", event.job.imageID, "path", event.image.Path, "err", err)
		}
	}
	delete(state.images, event.job.imageID)
	return nil
}
