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

type publicationState struct {
	clients         map[string]*clientPending
	finishedClients map[string]struct{}
}

func newPublicationState() *publicationState {
	return &publicationState{
		clients:         make(map[string]*clientPending),
		finishedClients: make(map[string]struct{}),
	}
}

func (s *publicationState) client(clientID string) *clientPending {
	client := s.clients[clientID]
	if client == nil {
		client = &clientPending{images: make(map[string]*pendingImage)}
		s.clients[clientID] = client
	}
	return client
}

func (s *publicationState) isFinished(clientID string) bool {
	_, finished := s.finishedClients[clientID]
	return finished
}

func (s *publicationState) finish(clientID string) *clientPending {
	s.finishedClients[clientID] = struct{}{}
	return s.clients[clientID]
}

func (s *publicationState) removeClient(clientID string) {
	delete(s.clients, clientID)
}

func (s *publicationState) removeImage(clientID, imageID string) {
	client := s.clients[clientID]
	if client == nil {
		return
	}
	delete(client.images, imageID)
	if len(client.images) == 0 {
		delete(s.clients, clientID)
	}
}

func (f *Fetcher) publishImages(ctx context.Context, cancel context.CancelCauseFunc, events <-chan pipelineEvent, registry *requestRegistry, work *clientWorkTracker) error {
	state := newPublicationState()
	var processingErr error
	for event := range events {
		if event.kind == clientFinished {
			if err := f.finishClient(event.job.clientID, event.done, state, registry); err != nil {
				processingErr = errors.Join(processingErr, err)
				cancel(err)
			}
			continue
		}
		if ctx.Err() != nil {
			// No empezar publicaciones al apagar. Las imágenes completas quedan en
			// cache para que la reentrega no repita el GET.
			if event.kind == requestReceived {
				event.receipt.nack()
			}
			continue
		}

		var err error
		switch event.kind {
		case requestReceived:
			key := requestKey{clientID: event.job.clientID, requestID: event.job.imageID}
			if state.isFinished(key.clientID) {
				event.receipt.ack()
				registry.complete(key)
				continue
			}
			if f.tombstones.Has(key.clientID) {
				client := state.client(key.clientID)
				if pending := client.images[key.requestID]; pending != nil {
					pending.receipts = append(pending.receipts, event.receipt)
				} else {
					client.images[key.requestID] = &pendingImage{receipts: []requestReceipt{event.receipt}}
				}
				continue
			}
			if f.outputConfirmed(key) {
				completePath, partialPath := imageCachePaths(f.imagesDir, key.clientID, key.requestID)
				if err := errors.Join(removeImageFile(completePath), removeImageFile(partialPath)); err != nil {
					slog.Warn("Failed to remove confirmed Q2 image cache", "clientID", key.clientID,
						"imageID", key.requestID, "err", err)
				}
				event.receipt.ack()
				registry.complete(key)
				continue
			}
			client := state.client(event.job.clientID)
			if pending := client.images[event.job.imageID]; pending != nil {
				pending.receipts = append(pending.receipts, event.receipt)
				continue
			}
			client.images[event.job.imageID] = &pendingImage{receipts: []requestReceipt{event.receipt}}
		case downloadFinished:
			if state.isFinished(event.job.clientID) || f.tombstones.Has(event.job.clientID) {
				err = f.removeFinishedImage(event)
				break
			}
			clientCtx, end, started := work.begin(event.job.clientID)
			if !started {
				err = f.removeFinishedImage(event)
				break
			}
			err = f.resolveImage(clientCtx, event, state.clients[event.job.clientID])
			clientFinished := isClientFinishedCancellation(clientCtx, err)
			end()
			if clientFinished {
				err = f.removeFinishedImage(event)
				break
			}
			if err == nil {
				registry.complete(requestKey{clientID: event.job.clientID, requestID: event.job.imageID})
				state.removeImage(event.job.clientID, event.job.imageID)
			}
		}
		if err != nil {
			processingErr = errors.Join(processingErr, err)
			cancel(err)
		}
	}

	// También quedan aca los pedidos registrados que nunca llegaron al
	// download worker.
	for clientID, client := range state.clients {
		if ctx.Err() == nil {
			err := fmt.Errorf("Q2 pipeline ended with pending work for client %q", clientID)
			processingErr = errors.Join(processingErr, err)
			cancel(err)
		}
		for _, pending := range client.images {
			for _, receipt := range pending.receipts {
				receipt.nack()
			}
		}
	}
	return processingErr
}

func (f *Fetcher) finishClient(clientID string, done chan error, state *publicationState, registry *requestRegistry) (err error) {
	if done != nil {
		defer func() { done <- err }()
	}
	client := state.finish(clientID)
	requestIDs := make(map[string]struct{})
	for _, requestID := range registry.requestIDs(clientID) {
		requestIDs[requestID] = struct{}{}
	}
	if client != nil {
		for requestID := range client.images {
			requestIDs[requestID] = struct{}{}
		}
	}
	if err := f.cleanupClient(clientID, requestIDs); err != nil {
		return err
	}
	state.removeClient(clientID)
	registry.removeClient(clientID)
	if client != nil {
		for _, pending := range client.images {
			for _, receipt := range pending.receipts {
				// reencolar el mensaje recrearía estado invalido
				receipt.ack()
			}
		}
	}
	return nil
}

func (f *Fetcher) removeFinishedImage(event pipelineEvent) error {
	if event.image == nil {
		return nil
	}
	if err := removeImageFile(event.image.Path); err != nil {
		return fmt.Errorf("removing image from finished Q2 client %q request %q: %w",
			event.job.clientID, event.job.imageID, err)
	}
	return nil
}

func (f *Fetcher) resolveImage(ctx context.Context, event pipelineEvent, state *clientPending) error {
	var pending *pendingImage
	if state != nil {
		pending = state.images[event.job.imageID]
	}
	exists := pending != nil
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
		errorKind := imageErrorKind(event.err)
		slog.Warn("Failed to download image from source, publishing result without image", "clientID", event.job.clientID,
			"imageID", event.job.imageID, "url", event.job.request.ImageRef, "errorKind", errorKind, "err", event.err)
		msg, err := inner.SerializeQ2Results(event.job.clientID, []result.Q2Result{{
			RequestID: event.job.imageID,
			Name:      event.job.request.Name,
			Url:       event.job.request.Url,
			ErrorKind: errorKind,
		}})
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := f.publisher.Publish(event.job.clientID, *msg); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return err
		}
	} else {
		slog.Debug("Starting Q2 image publication", "clientID", event.job.clientID, "imageID", event.job.imageID)
		if err := f.publishDownloadedImage(ctx, event.job.clientID, event.job.imageID, event.job.request, event.image); err != nil {
			return err
		}
		slog.Debug("Published complete image", "clientID", event.job.clientID, "imageID", event.job.imageID)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	key := requestKey{clientID: event.job.clientID, requestID: event.job.imageID}
	if err := f.confirmOutput(key); err != nil {
		return fmt.Errorf("persisting confirmed Q2 output: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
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
	return nil
}
