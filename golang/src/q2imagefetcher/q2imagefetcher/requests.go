package q2imagefetcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
)

type downloadJob struct {
	clientID string
	imageID  string
	request  inner.ImageDownloadRequest
}

type requestReceipt struct {
	ack  func()
	nack func()
}

type requestKey struct {
	clientID  string
	requestID string
}

type eventKind uint8

const (
	requestReceived eventKind = iota
	downloadFinished
)

// Para enviar metadatos y la ruta del archivo temporal
type pipelineEvent struct {
	kind    eventKind
	job     downloadJob
	receipt requestReceipt
	image   *DownloadedImage
	err     error
}

type requestRegistry struct {
	mu       sync.Mutex
	requests map[requestKey]inner.ImageDownloadRequest
}

func newRequestRegistry() *requestRegistry {
	return &requestRegistry{requests: make(map[requestKey]inner.ImageDownloadRequest)}
}

func (r *requestRegistry) register(key requestKey, request inner.ImageDownloadRequest) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	previous, exists := r.requests[key]
	if exists && previous != request {
		return false, fmt.Errorf("conflicting Q2 image download request: client %q request %q", key.clientID, key.requestID)
	}
	if exists {
		return false, nil
	}
	r.requests[key] = request
	return true, nil
}

func (r *requestRegistry) complete(key requestKey) {
	r.mu.Lock()
	delete(r.requests, key)
	r.mu.Unlock()
}

func (f *Fetcher) receiveRequests(ctx context.Context, cancel context.CancelCauseFunc, jobs chan<- downloadJob, events chan<- pipelineEvent, registry *requestRegistry) error {
	var processingErr error
	consumeErr := f.downloadsQueue.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
		if ctx.Err() != nil {
			nack()
			return
		}
		event, legacyEOF, err := f.readRequest(msg)
		if err != nil {
			processingErr = err
			cancel(err)
			nack()
			return
		}
		if legacyEOF {
			slog.Debug("Ignoring legacy Q2 image downloads EOF", "clientID", event.job.clientID)
			ack()
			return
		}
		startDownload := false
		key := requestKey{clientID: event.job.clientID, requestID: event.job.imageID}
		first, err := registry.register(key, event.job.request)
		if err != nil {
			processingErr = err
			cancel(err)
			nack()
			return
		}
		startDownload = first && !f.outputConfirmed(key)
		event.receipt = requestReceipt{ack: ack, nack: nack}
		select {
		case <-ctx.Done():
			nack()
			return
		case events <- event:
			// Desde este envío, el publicador es dueño del ACK/NACK
		}
		if startDownload {
			// El registro se encola antes de que pueda terminar la descarga
			select {
			case <-ctx.Done():
			case jobs <- event.job:
			}
		}
	})
	if consumeErr != nil {
		cancel(consumeErr)
	}
	return errors.Join(processingErr, consumeErr)
}

func (f *Fetcher) readRequest(msg middleware.Message) (pipelineEvent, bool, error) {
	request, err := inner.DeserializeImageDownload(&msg)
	if err != nil {
		return pipelineEvent{}, false, err
	}
	if strings.TrimSpace(request.ClientID) == "" {
		return pipelineEvent{}, false, fmt.Errorf("image download message has no client_id")
	}
	event := pipelineEvent{job: downloadJob{clientID: request.ClientID}}
	switch request.Type {
	case inner.MsgData:
		if request.Request == nil || strings.TrimSpace(request.Request.RequestID) == "" || strings.TrimSpace(request.Request.ImageRef) == "" {
			return pipelineEvent{}, false, fmt.Errorf("image download requires a request with request_id and image_ref")
		}
		event.kind = requestReceived
		event.job.imageID = request.Request.RequestID
		event.job.request = *request.Request
	case inner.MsgEOF:
		if request.Request != nil {
			return pipelineEvent{}, false, fmt.Errorf("image downloads EOF must not contain a request")
		}
		return event, true, nil
	default:
		return pipelineEvent{}, false, fmt.Errorf("unexpected image download message type: %d", request.Type)
	}
	return event, false, nil
}
