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
	clientFinished
)

// Para enviar metadatos y la ruta del archivo temporal
type pipelineEvent struct {
	kind    eventKind
	job     downloadJob
	receipt requestReceipt
	image   *DownloadedImage
	err     error
	done    chan error
}

type requestRegistry struct {
	mu      sync.Mutex
	clients map[string]map[string]inner.ImageDownloadRequest
}

type clientWork struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	active   int
	stopping bool
	idle     chan struct{}
}

type clientWorkTracker struct {
	parent  context.Context
	mu      sync.Mutex
	clients map[string]*clientWork
}

func newRequestRegistry() *requestRegistry {
	return &requestRegistry{clients: make(map[string]map[string]inner.ImageDownloadRequest)}
}

func newClientWorkTracker(parent context.Context) *clientWorkTracker {
	return &clientWorkTracker{parent: parent, clients: make(map[string]*clientWork)}
}

func (t *clientWorkTracker) begin(clientID string) (context.Context, func(), bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	work := t.clients[clientID]
	if work == nil {
		ctx, cancel := context.WithCancelCause(t.parent)
		work = &clientWork{ctx: ctx, cancel: cancel, idle: make(chan struct{})}
		t.clients[clientID] = work
	}
	if work.stopping {
		return work.ctx, nil, false
	}
	work.active++
	return work.ctx, func() { t.end(work) }, true
}

func (t *clientWorkTracker) end(work *clientWork) {
	t.mu.Lock()
	defer t.mu.Unlock()
	work.active--
	if work.stopping && work.active == 0 {
		close(work.idle)
	}
}

func (t *clientWorkTracker) stopAndWait(ctx context.Context, clientID string) error {
	t.mu.Lock()
	work := t.clients[clientID]
	if work == nil {
		workCtx, cancel := context.WithCancelCause(t.parent)
		work = &clientWork{ctx: workCtx, cancel: cancel, idle: make(chan struct{})}
		t.clients[clientID] = work
	}
	var stop context.CancelCauseFunc
	if !work.stopping {
		work.stopping = true
		stop = work.cancel
		if work.active == 0 {
			close(work.idle)
		}
	}
	idle := work.idle
	t.mu.Unlock()

	if stop != nil {
		stop(errClientFinished)
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (r *requestRegistry) register(key requestKey, request inner.ImageDownloadRequest) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	requests := r.clients[key.clientID]
	if requests == nil {
		requests = make(map[string]inner.ImageDownloadRequest)
		r.clients[key.clientID] = requests
	}
	previous, exists := requests[key.requestID]
	if exists && previous != request {
		return false, fmt.Errorf("conflicting Q2 image download request: client %q request %q", key.clientID, key.requestID)
	}
	if exists {
		return false, nil
	}
	requests[key.requestID] = request
	return true, nil
}

func (r *requestRegistry) complete(key requestKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	requests := r.clients[key.clientID]
	delete(requests, key.requestID)
	if len(requests) == 0 {
		delete(r.clients, key.clientID)
	}
}

func (r *requestRegistry) removeClient(clientID string) {
	r.mu.Lock()
	delete(r.clients, clientID)
	r.mu.Unlock()
}

func (r *requestRegistry) requestIDs(clientID string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	requests := r.clients[clientID]
	requestIDs := make([]string, 0, len(requests))
	for requestID := range requests {
		requestIDs = append(requestIDs, requestID)
	}
	return requestIDs
}

func (f *Fetcher) receiveRequests(ctx context.Context, cancel context.CancelCauseFunc, jobs chan<- downloadJob, events chan<- pipelineEvent, registry *requestRegistry, work *clientWorkTracker) error {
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
		if f.tombstones.Has(event.job.clientID) {
			if err := work.stopAndWait(ctx, event.job.clientID); err != nil {
				processingErr = err
				cancel(err)
				nack()
				return
			}
			if err := f.removeCachedImage(event.job.clientID, event.job.imageID); err != nil {
				processingErr = err
				cancel(err)
				nack()
				return
			}
			slog.Debug("Discarding Q2 image request of a finished client", "clientID", event.job.clientID,
				"imageID", event.job.imageID)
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
